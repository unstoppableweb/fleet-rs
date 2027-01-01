//! Create, remove and crash-recovery of single worktrees.

use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{Project, Worktree, WorktreeCreation, WorktreeState};
use fleet_core::{OperationId, Slug, Timestamp, WorktreeId};
use fleet_git::{GitCall, GitError, Priority, mirror, worktree};
use fleet_proc::holders::ProcessIdentity;
use fleet_protocol::event::EventBody;
use fleet_protocol::response::WorktreeEntry;
use fleet_store::{OperationState, StoreError, WriteCmd};

use super::base::{is_default_base, normalize_base};
use super::{Inner, ledger, map_git};
use crate::error::{ServiceError, ServiceResult};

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

/// What a removal may do at the checkout path. Decided once, before the
/// removal is recorded; teardown never widens it.
pub(super) enum Teardown {
    /// Drop only the row. Whatever is at the path stays.
    RowOnly,
    /// Trash the checkout, which has no changes.
    Checkout(fleet_git::reaper::DirectoryPin),
    /// Trash whatever is in the directory: the caller asked for force.
    Force,
}

/// Asks `look` on its own thread, four at a time, for at most `seconds`. One that hangs keeps its
/// place. Not `spawn_blocking`: the end of the runtime waits for such a task without a limit.
pub(super) async fn look_within<T: Send + 'static>(
    (places, seconds): (usize, u64), // Removals have the places 0, reuses the places 1.
    look: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    use tokio::sync::Semaphore;
    static PLACES: [Semaphore; 2] = [const { Semaphore::const_new(4) }; 2];
    let limit = std::time::Duration::from_secs(if cfg!(test) { seconds.min(4) } else { seconds });
    let answer = async {
        let turn = PLACES[places].acquire().await.ok()?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let run = move || drop((tx.send(look()), turn));
        let thread = std::thread::Builder::new().name("fleet-look".into());
        thread.spawn(run).ok()?;
        rx.await.ok()
    };
    tokio::time::timeout(limit, answer).await.ok().flatten()
}

/// At most five programs by name and pid. An earlier fleetd started the first `ours`.
fn name_programs(programs: &[ProcessIdentity], ours: usize) -> String {
    let name = |(at, found): (usize, &ProcessIdentity)| {
        let origin = (at < ours).then_some(", started by Fleet before its last restart");
        let origin = origin.unwrap_or_default();
        format!("{} (pid {}{origin})", found.program, found.pid)
    };
    let mut names: Vec<String> = programs.iter().take(5).enumerate().map(name).collect();
    if programs.len() > names.len() {
        names.push(format!("and {} more", programs.len() - names.len()));
    }
    names.join(", ")
}

/// Outcome of trying to claim a worktree for crash recovery.
enum Claimed {
    Yes(Busy, Box<Worktree>, bool),
    /// Someone else (boot or a retried create) is settling it right now.
    Busy,
    /// Nothing to settle (gone, or no longer `Creating`/`Removing`).
    Settled,
}

fn refuse_dirty(row: &Worktree, st: &fleet_core::model::WorktreeStatus) -> ServiceResult<()> {
    if !st.is_dirty() {
        return Ok(());
    }
    Err(ServiceError::conflict(format!(
        "worktree {} has uncommitted changes ({} staged, {} unstaged, {} untracked, \
         {} conflicted). Commit them or save the files, or let the person decide",
        row.slug, st.staged, st.unstaged, st.untracked, st.conflicted
    )))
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
                self.settle_recorded(id, &prior).await?;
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
                if let Some(row) = self.worktree_row(id).await? {
                    let retry = matches!(
                        prior.state,
                        OperationState::Running | OperationState::Failed
                    ) && matches!(row.state, WorktreeState::Failed { .. })
                        && tokio::fs::symlink_metadata(&row.path)
                            .await
                            .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound);
                    if !retry {
                        let reason = match row.state {
                            WorktreeState::Failed { reason } => reason,
                            WorktreeState::Removing { .. } => {
                                "worktree removal already in progress".into()
                            }
                            WorktreeState::Creating { .. } => {
                                "worktree is still being created".into()
                            }
                            WorktreeState::Archived => "recorded worktree is archived".into(),
                            WorktreeState::Ready => "recorded worktree is not ready".into(),
                        };
                        return Err(ServiceError::conflict(reason));
                    }
                }
            }
        }

        if let Some(slug) = &slug {
            Slug::parse_reason(slug.as_str()).map_err(|reason| {
                ServiceError::invalid(format!("invalid slug `{slug}`: {reason}"))
            })?;
        }

        let project = self.ready_project(project_id).await?;
        #[cfg(windows)]
        {
            let (wt, ps, sl) = (
                self.deps.paths.worktrees.clone(),
                project.slug.clone(),
                slug.clone(),
            );
            tokio::task::spawn_blocking(move || {
                let p = wt.join(ps.as_str());
                let c = std::fs::canonicalize(&p)
                    .unwrap_or_else(|_| std::fs::canonicalize(&wt).unwrap_or(wt).join(ps.as_str()));
                if let Some(s) = &sl {
                    fleet_git::git_path_arg(&c.join(s.as_str())).map_err(map_git)?;
                } else {
                    pick_auto_slug(&c)?;
                }
                ServiceResult::Ok(())
            })
            .await
            .map_err(|e| ServiceError::internal(format!("preflight worktree path: {e}")))??;
        }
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
        let row = self
            .reserve(&project, &op, slug, branch, base, base_branch)
            .await?;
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
            Err(e) => Err(self.fail_create(&op, row, e).await),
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
        #[cfg(windows)]
        let root = tokio::fs::canonicalize(&self.deps.paths.worktrees).await;
        #[cfg(windows)]
        let check = tokio::fs::canonicalize(&parent).await.unwrap_or_else(|_| {
            root.as_deref()
                .unwrap_or(&self.deps.paths.worktrees)
                .join(project.slug.as_str())
        });
        #[cfg(windows)]
        let mut first = if let Some(s) = &slug {
            fleet_git::git_path_arg(&check.join(s.as_str())).map_err(map_git)?;
            None
        } else {
            Some(pick_auto_slug(&check)?)
        };
        #[cfg(not(windows))]
        let mut first: Option<Slug> = None;
        tokio::fs::create_dir_all(&parent)
            .await
            .map_err(|e| ServiceError::internal(format!("create {}: {e}", parent.display())))?;
        // Git stores real paths; keep ours identical so lookups by path agree.
        let parent = tokio::fs::canonicalize(&parent)
            .await
            .map_err(|e| ServiceError::internal(format!("resolve {}: {e}", parent.display())))?;
        let explicit = slug.is_some();
        for _ in 0..MAX_SLUG_ATTEMPTS {
            let next = first.take().or_else(|| slug.clone());
            let slug = next.map_or_else(|| pick_auto_slug(&parent), Ok)?;
            let path = parent.join(slug.as_str());
            fleet_git::git_path_arg(&path).map_err(map_git)?;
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
                    self.state.write().insert(row.clone(), None);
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
                 or run `fleet wt rm {}`",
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
        let published = {
            let mut st = self.state.write();
            st.set_row(row.clone());
            if admin.is_none() {
                tokio::spawn(self.clone().retry_admins(vec![row.id]));
            }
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

    async fn rollback_create(
        &self,
        row: &Worktree,
        operation: Option<WriteCmd>,
        error: ServiceError,
    ) -> ServiceError {
        let empty = {
            let _order = self.order_lock(row.project_id).await;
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
            cmds.extend(operation);
            cmds.push(WriteCmd::DeleteWorktree(row.id));
            if let Err(err) = self.deps.store.write(WriteCmd::Batch(cmds)).await {
                tracing::error!(worktree = %row.id, error = %err, "could not release reserved worktree row");
                if let Some(entry) = self.state.write().get_mut(row.id) {
                    entry.rollback_error = Some(Box::new(error.clone()));
                }
                return error;
            }
            if let Some(change) = &group_change {
                self.apply_group_change(change);
            }
            let empty = self.state.write().remove(row.id).is_some_and(|(_, e)| e);
            self.deps.bus.publish(EventBody::WorktreeRemoved {
                id: row.id,
                project: row.project_id,
            });
            if let Some(change) = &group_change {
                self.publish_group_removals(change);
            }
            empty
        };
        if empty {
            self.drop_watcher(row.project_id).await;
        }
        error
    }

    /// Phase 2 failed. Operational failures leave a `Failed` row for the
    /// user to inspect or remove; request errors (taken branch, bad ref)
    /// give the reservation back, as nothing happened that needs attention.
    async fn fail_create(
        &self,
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
                | GitError::MissingCheckout { .. }
                | GitError::PathExists(_)
        );
        if request_error {
            let cmd = op.cmd(OperationState::Failed, row.id);
            self.rollback_create(&row, cmd, map_git(error)).await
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
            map_git(error)
        }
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
        let entry = st.get_mut(id).ok_or_else(|| self.unknown(id))?;
        if entry.busy || (entry.draining && !force) {
            return Err(ServiceError::conflict(
                "worktree removal already in progress",
            ));
        }
        match entry.row.state {
            WorktreeState::Creating { .. } => {
                return Err(ServiceError::conflict("worktree is still being created"));
            }
            WorktreeState::Removing { .. } if !entry.removal_path_done => {
                return Err(ServiceError::conflict(
                    "worktree removal already in progress",
                ));
            }
            // Only the row of an ended removal is left.
            WorktreeState::Removing { .. }
            | WorktreeState::Ready
            | WorktreeState::Archived
            | WorktreeState::Failed { .. } => {}
        }
        if !force && entry.leases > 0 {
            // Refused: leave `draining` as the caller had it.
            return Err(ServiceError::conflict(format!(
                "worktree {} is in use by {} session{}; end them when their work is finished, \
                 or let the person decide",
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

    pub(super) async fn remove(
        self: &Arc<Self>,
        id: WorktreeId,
        force: bool,
    ) -> ServiceResult<Option<String>> {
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
        if !force && let Some(broker) = self.broker.get().and_then(std::sync::Weak::upgrade) {
            broker.settle_worktree_mail(id, false).await?;
        }
        let project = self.project(row.project_id).await?;
        let path_done = self
            .state
            .read()
            .get(id)
            .is_some_and(|e| e.removal_path_done);
        let teardown = if path_done {
            Teardown::RowOnly
        } else if force {
            Teardown::Force
        } else {
            self.plan_removal(&project, &row).await?
        };
        let programs = match teardown {
            Teardown::RowOnly => None,
            Teardown::Checkout(_) | Teardown::Force => self.programs_in(&row, force).await?,
        };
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
        self.finish_removal(&project, &removing, teardown, Some(row.state), programs)
            .await
    }

    /// Names the programs that still work in the checkout. One that an earlier
    /// fleetd started (recorded pid and start time) refuses without `force`. Fleet
    /// signals none: a saved pid is not its child. A later start is not seen.
    async fn programs_in(&self, row: &Worktree, force: bool) -> ServiceResult<Option<String>> {
        let (slug, path) = (&row.slug, row.path.clone());
        let mut found = match look_within((0, 5), move || fleet_proc::holders::look(&path)).await {
            Some(Ok(found)) if found.is_empty() => return Ok(None),
            Some(Ok(found)) => found,
            failed => {
                tracing::warn!(worktree = %row.id, ?failed, "could not look for programs");
                let text = "Fleet could not check if programs still work in the folder of";
                return Ok(Some(format!("{text} {slug}.")));
            }
        };
        let children = self.deps.supervisor.orphan_registry();
        let records = children.map_or_else(Vec::new, fleet_proc::OrphanRegistry::inherited);
        let records: Vec<_> = records.iter().map(|r| (r.pid, r.start_time)).collect();
        let earlier = |p: &ProcessIdentity| records.contains(&(p.pid, Some(p.start_time)));
        found.sort_by_key(|program| !earlier(program));
        let ours = found.partition_point(earlier);
        if ours > 0 && !force {
            let names = name_programs(&found[..ours], 0);
            return Err(ServiceError::conflict(format!(
                "worktree {slug} was not removed: programs that Fleet started before its last \
                 restart still work in it: {names}. Wait until they end, or let the person decide"
            )));
        }
        let names = name_programs(&found, ours);
        Ok(Some(format!(
            "Programs still work in the folder of {slug}: {names}. Fleet did not stop them, \
             and they go on."
        )))
    }

    /// Fresh `git status` (the cache may be stale): uncommitted work is
    /// never discarded without `force`.
    pub(super) async fn refuse_if_dirty(&self, row: &Worktree) -> ServiceResult<()> {
        let mut checked = fleet_git::status::status_for_removal(&self.deps.git, &row.path).await;
        if checked.as_ref().is_ok_and(|(st, ..)| !st.is_dirty()) {
            let keep = super::reuse::kept_roots(&self.project(row.project_id).await?);
            let ignored =
                fleet_git::status::refuse_ignored_files(&self.deps.git, &row.path, &keep).await;
            checked = ignored.and(checked);
        }
        match checked {
            Ok((st, ..)) => refuse_dirty(row, &st),
            Err(GitError::RemovalRefused(why)) => Err(ServiceError::conflict(format!(
                "worktree {} was not recycled: {why}. Solve this first, or let the person decide",
                row.slug
            ))),
            // A checkout that is already gone has nothing to lose.
            Err(_) if !tokio::fs::try_exists(&row.path).await.unwrap_or(true) => Ok(()),
            Err(e) => Err(map_git(e)),
        }
    }

    /// Decides what a removal without force may touch. Reads only.
    async fn plan_removal(&self, project: &Project, row: &Worktree) -> ServiceResult<Teardown> {
        let refuse = |problem: &str| {
            ServiceError::conflict(format!(
                "worktree {} at {} was not removed: {problem}. Solve this first, \
                 or let the person decide",
                row.slug,
                row.path.display()
            ))
        };
        let problem = match self.check_dir(project, row).await {
            // Only the directory fleet allocated for this row is ever removed;
            // a row whose path points anywhere else (a hand-edited or corrupt
            // store) just loses its row.
            Ok(false) => {
                tracing::warn!(
                    path = %row.path.display(),
                    worktree = %row.id,
                    "worktree path is not the directory fleet allocated for it; leaving it in place"
                );
                return Ok(Teardown::RowOnly);
            }
            Err(e) => format!("could not check its directory: {e}"),
            Ok(true) => {
                let pin = match fleet_git::reaper::DirectoryPin::open(&row.path).await {
                    Ok(pin) => pin,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(Teardown::RowOnly);
                    }
                    Err(_) => return Err(refuse("could not open its directory")),
                };
                match fleet_git::status::status_for_removal(&self.deps.git, &row.path).await {
                    Ok((st, _, links)) => {
                        refuse_dirty(row, &st)?;
                        if let Some(admin) = self.owned_admin(project, row).await {
                            let data = fleet_git::status::submodule_data(links, &admin).await;
                            let keep = super::reuse::kept_roots(project);
                            match fleet_git::status::refuse_ignored_files(
                                &self.deps.git,
                                &row.path,
                                &keep,
                            )
                            .await
                            .and(data)
                            {
                                Err(GitError::RemovalRefused(why)) => return Err(refuse(&why)),
                                checked => checked.map_err(map_git)?,
                            }
                            if !fleet_git::reaper::DirectoryPin::open(&row.path)
                                .await
                                .is_ok_and(|current| current == pin)
                            {
                                return Err(refuse("checkout directory changed"));
                            }
                            return Ok(Teardown::Checkout(pin.require_unlocked(&admin, keep)));
                        }
                        return Err(refuse(
                            "it is not the checkout that fleet made for this worktree",
                        ));
                    }
                    // Only after a good status, so the checkout was there.
                    Err(GitError::RemovalRefused(why)) => return Err(refuse(&why)),
                    Err(e) => format!("could not read git status: {e}"),
                }
            }
        };
        // A checkout that is already gone has nothing to lose.
        if let Err(e) = tokio::fs::symlink_metadata(&row.path).await
            && e.kind() == std::io::ErrorKind::NotFound
        {
            return Ok(Teardown::RowOnly);
        }
        Err(refuse(&problem))
    }

    /// Trash the checkout, reap it in the background, drop the row. The
    /// row is deleted rather than archived: the table stays proportional to
    /// live worktrees (the branch and its commits remain in the mirror).
    /// Recovery calls this only to drop the row.
    pub(super) async fn finish_removal(
        self: &Arc<Self>,
        project: &Project,
        row: &Worktree,
        teardown: Teardown,
        previous: Option<WorktreeState>,
        programs: Option<String>,
    ) -> ServiceResult<Option<String>> {
        // An attached checkout is the user's: nothing here may ever trash it,
        // whatever state its row claims to be in.
        if row.origin.is_attached() {
            return Err(ServiceError::invalid(format!(
                "worktree {} is attached from your own repository and is never deleted by fleet",
                row.slug
            )));
        }
        self.scheduler.forget(&row.id);
        let force = matches!(teardown, Teardown::Force);
        let mut checkout_removed = false;
        let mut registration_cleared = false;
        let mut moved = None;
        let trashed = match teardown {
            Teardown::RowOnly => Ok(None),
            Teardown::Checkout(_) | Teardown::Force => match self.check_dir(project, row).await {
                Ok(true) => worktree::remove_checked(
                    &self.deps.git,
                    &project.mirror_path,
                    &row.path,
                    &self.deps.paths.trash,
                    match teardown {
                        Teardown::Checkout(pin) => Some(pin),
                        _ => None,
                    },
                )
                .await
                .map(|removed| {
                    checkout_removed = removed.checkout_removed;
                    registration_cleared = removed.registration_cleared;
                    removed.trashed
                }),
                _ if !force => Err(GitError::InvalidInput("checkout directory changed".into())),
                check => {
                    tracing::warn!(
                        path = %row.path.display(),
                        worktree = %row.id,
                        reason = %check.err().map_or_else(|| "path differs from allocated directory".to_owned(), |e| e.to_string()),
                        "could not confirm the worktree directory; leaving it in place"
                    );
                    Ok(None)
                }
            },
        };
        match trashed {
            Err(GitError::RemovalRefused(reason)) => {
                let state = previous.unwrap_or_else(|| WorktreeState::Failed {
                    reason: reason.clone(),
                });
                self.settle_row(row, state, false).await;
                self.scheduler
                    .mark_dirty(row.id, row.path.clone(), Priority::Visible);
                return Err(ServiceError::conflict(reason));
            }
            Ok(Some(entry)) => {
                moved = Some(entry.clone());
                self.reaper.enqueue(entry).await;
            }
            Ok(None) => {}
            Err(GitError::InvalidInput(_)) if force => {
                // Not a linked worktree: the leftovers of a failed create.
                // `check_dir` held above, so the directory is the one fleet
                // allocated for this row: clear it (otherwise its slug stays
                // blocked forever).
                tracing::warn!(worktree = %row.id, "no proven worktree registration");
                match worktree::trash_path_with_deletion(
                    &row.path,
                    &self.deps.paths.trash,
                    &mut checkout_removed,
                )
                .await
                {
                    Ok(Some(entry)) => {
                        checkout_removed = true;
                        moved = Some(entry.clone());
                        self.reaper.enqueue(entry).await;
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
        let order = self.order_lock(row.project_id).await;
        let current = self.state.write().get_mut(row.id).map_or_else(
            || row.clone(),
            |entry| {
                entry.removal_path_done = true;
                entry.row.clone()
            },
        );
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
        self.end_mail(row.id).await;
        if empty {
            // No worktrees left: stop watching so the mirror can be deleted
            // (a live watcher would recreate its `worktrees/` directory).
            self.drop_watcher(project.id).await;
        }
        let note = if registration_cleared {
            None
        } else if checkout_removed {
            Some(format!(
                "Branch {} may still be in use by Git, and that Git can later clean up the same path. Use another name for a new worktree. Removed: {}",
                row.branch, row.slug
            ))
        } else {
            Some(format!(
                "Get your files back before you use branch {} again. Fleet no longer tracks this worktree. Its files, if they exist: {}",
                row.branch,
                row.path.display()
            ))
        };
        let place = moved.filter(|_| programs.is_some()).map(|path| {
            let path = path.display();
            format!("The folder is now {path}, and Fleet deletes it there.")
        });
        let texts: Vec<String> = [programs, place, note].into_iter().flatten().collect();
        Ok((!texts.is_empty()).then(|| texts.join(" ")))
    }

    /// Whether `row.path` is exactly the directory fleet allocates for this
    /// row: `<worktrees>/<project slug>/<slug>`.
    pub(super) async fn owns_dir(&self, project: &Project, row: &Worktree) -> bool {
        let root = &self.deps.paths.worktrees;
        self.check_dir(project, row).await.unwrap_or_else(|_| {
            row.path == root.join(project.slug.as_str()).join(row.slug.as_str())
        })
    }

    /// Like [`Self::owns_dir`]; fails when the worktrees directory cannot be
    /// resolved, so that a path in it cannot be told from any other.
    async fn check_dir(&self, project: &Project, row: &Worktree) -> std::io::Result<bool> {
        let root = &self.deps.paths.worktrees;
        let resolved = tokio::fs::canonicalize(root).await;
        #[cfg(feature = "test-support")]
        let resolved = if self
            .unresolved_worktrees_root
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            Err(std::io::ErrorKind::PermissionDenied.into())
        } else {
            resolved
        };
        Ok(row.path
            == resolved?
                .join(project.slug.as_str())
                .join(row.slug.as_str()))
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
        let mut row = row.clone();
        row.recyclable_since = None; // no retry of a failed reuse
        self.settle_row(&row, WorktreeState::Failed { reason }, leave_group)
            .await;
    }

    async fn settle_row(&self, row: &Worktree, state: WorktreeState, leave_group: bool) {
        let mut next = Worktree {
            state,
            ..row.clone()
        };
        let _order = self.order_lock(next.project_id).await;
        if let Err(e) = self.preserve_rank(&mut next).await {
            tracing::error!(worktree = %row.id, error = %e, "could not read the worktree rank before settling the row");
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
                ..next.clone()
            }
        } else {
            next.clone()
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
                tracing::error!(worktree = %row.id, error = %e, "could not persist settled worktree");
                false
            }
        };
        let settled = if stored { persisted } else { next };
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
        admin: Result<Option<CompactString>, String>,
        listing_error: Option<&str>,
    ) -> bool {
        let (_busy, row, removal_path_done) = match self.claim_for_recovery(id) {
            Claimed::Yes(busy, row, path_done) => (busy, *row, path_done),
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
                let registered =
                    matches!(admin, Ok(Some(_))).then(|| row.path.display().to_string());
                let checkout = match tokio::fs::symlink_metadata(row.path.join(".git")).await {
                    Ok(_) if registered.is_some() => {
                        let link = super::boot::link_name(&project.mirror_path, &row).await;
                        Ok(link.map(|(_, name)| name))
                    }
                    Ok(_) => admin,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => admin.map(|_| None),
                    Err(e) => Err(format!("cannot check .git during create recovery: {e}")),
                };
                let unverified = listing_error.filter(|_| matches!(checkout, Ok(None)));
                let checkout = match checkout {
                    Ok(Some(admin)) => {
                        match worktree::add_unfinished(&project.mirror_path, &admin).await {
                            Ok(unfinished) => Ok((!unfinished).then_some(admin)),
                            Err(e) => Err(format!("cannot check the lock of an add: {e}")),
                        }
                    }
                    other => other,
                };
                if let Err(reason) = checkout {
                    self.mark_failed_with_group_leave(&row, reason, true).await;
                } else if let Ok(Some(admin)) = checkout {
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
                    let published = {
                        let mut st = self.state.write();
                        st.set_row(ready.clone());
                        st.set_admin(ready.id, Some(admin));
                        st.get(ready.id)
                            .map_or_else(|| ready.clone(), |entry| entry.row.clone())
                    };
                    tracing::info!(worktree = %ready.id, "recovered interrupted create: checkout is complete");
                    self.deps
                        .bus
                        .publish(EventBody::WorktreeUpserted(published));
                } else {
                    // Git links its folder to the mirror before it fills it.
                    // Without that link nothing proves who made this folder,
                    // and an add that never ended left files out.
                    let reason = match tokio::fs::symlink_metadata(&row.path).await {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => registered
                            .map_or_else(
                                || "interrupted".to_owned(),
                                |kept| format!("create interrupted; registration kept for {kept}"),
                            ),
                        _ if let Some(error) = unverified => error.to_owned(),
                        _ => format!(
                            "create interrupted; look into the folder first; files kept at {}. Check \
                             that no Git still works there, save what is needed, and let the person \
                             remove {}",
                            row.path.display(),
                            row.id
                        ),
                    };
                    self.mark_failed_with_group_leave(&row, reason, true).await;
                    tracing::warn!(worktree = %row.id, "recovered interrupted create: marked failed");
                }
            }
            WorktreeState::Removing { .. } => {
                let plan = if removal_path_done {
                    Ok(Teardown::RowOnly)
                } else {
                    self.plan_removal(project, &row).await
                };
                match plan {
                    Err(e) => {
                        let (path, why) = (row.path.display(), e.message);
                        let reason = format!("removal interrupted; checkout kept at {path}: {why}");
                        self.mark_failed(&row, reason).await;
                    }
                    // The previous run may have moved the checkout already,
                    // and this one came back later: ask for a new order.
                    Ok(Teardown::Checkout(_)) => {
                        let path = row.path.display();
                        let reason = format!("removal interrupted; checkout kept at {path}");
                        self.mark_failed(&row, reason).await;
                    }
                    Ok(teardown) => {
                        let ended = self.finish_removal(project, &row, teardown, None, None);
                        if let Err(e) = ended.await {
                            tracing::warn!(worktree = %row.id, error = %e.message, "could not finish interrupted removal");
                        }
                    }
                }
            }
            WorktreeState::Ready | WorktreeState::Archived | WorktreeState::Failed { .. } => {}
        }
        true
    }

    pub(super) async fn settle_recorded(
        self: &Arc<Self>,
        id: WorktreeId,
        prior: &fleet_store::Operation,
    ) -> ServiceResult<()> {
        let rollback = self.state.read().get(id).and_then(|entry| {
            let error = entry.rollback_error.as_deref()?;
            Some((error.clone(), entry.row.clone()))
        });
        if let Some((error, row)) = rollback {
            let mut op = prior.clone();
            op.state = OperationState::Failed;
            op.updated_at = Timestamp::now();
            let cmd = Some(WriteCmd::UpsertOperation(op));
            return Err(self.rollback_create(&row, cmd, error).await);
        }
        self.settle_interrupted(id).await;
        Ok(())
    }

    /// Settles `id` if a previous run left it `Creating`/`Removing`, waiting
    /// for a concurrent settler (boot recovery) if there is one. Used by a
    /// retried idempotent create, which must see the final state of the row
    /// its first attempt recorded.
    async fn settle_interrupted(self: &Arc<Self>, id: WorktreeId) {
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
            let admin = if matches!(row.state, WorktreeState::Creating { .. }) {
                worktree::admin_for_path(&project.mirror_path, &row.path)
                    .await
                    .map_err(|e| format!("cannot look up worktree admin directory: {e}"))
            } else {
                Ok(None)
            };
            if self.recover_row(&project, id, admin, None).await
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
        let removal_path_done = entry.removal_path_done;
        drop(st);
        Claimed::Yes(
            Busy {
                inner: Arc::clone(self),
                id,
            },
            Box::new(row),
            removal_path_done,
        )
    }
}

#[cfg(windows)]
fn pick_auto_slug(parent: &std::path::Path) -> ServiceResult<Slug> {
    use std::os::windows::ffi::OsStrExt as _;
    let p = fleet_git::git_path_arg(parent).map_err(map_git)?;
    let cap =
        fleet_git::MAX_WIN_GIT_PATH_UNITS.saturating_sub(p.as_os_str().encode_wide().count() + 1);
    Slug::generate_max_len(cap)
        .ok_or_else(|| ServiceError::invalid("worktree path exceeds Windows 200-character limit"))
}

#[cfg(not(windows))]
#[allow(clippy::unnecessary_wraps, reason = "fallible on Windows")]
fn pick_auto_slug(_: &std::path::Path) -> ServiceResult<Slug> {
    Ok(Slug::generate())
}

#[cfg(all(test, unix))]
mod look_tests {
    #![allow(clippy::unwrap_used, reason = "test setup and assertions")]

    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(30);

    /// A look that hangs until its sender is gone.
    fn hang() -> (mpsc::Sender<()>, impl FnOnce() -> bool + Send + 'static) {
        let (hold, wait) = mpsc::channel();
        (hold, move || wait.recv().is_ok())
    }

    fn git(at: &std::path::Path, args: &str) -> String {
        let mut git = std::process::Command::new("git");
        git.args(["-c", "user.name=test", "-c", "user.email=test"]);
        git.env("GIT_CONFIG_GLOBAL", "/dev/null").current_dir(at);
        let ran = git.args(args.split(' ')).output().unwrap();
        assert!(ran.status.success(), "{args}: {ran:?}");
        String::from_utf8(ran.stdout).unwrap()
    }

    #[tokio::test]
    async fn looks_that_hang_stop_a_reuse_but_no_removal_and_no_runtime() {
        let dir = crate::test_tempdir::tempdir().unwrap();
        let path = dir.path().join("source");
        std::fs::create_dir(&path).unwrap();
        for args in ["init -qb main", "commit --allow-empty -qm initial"] {
            git(&path, args);
        }
        let kernel = crate::test_support::open(
            crate::Paths::new(dir.path().join("fleet")),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::default(),
        )
        .await
        .unwrap();
        let ctx = crate::ctx::RequestCtx::internal();
        let source = fleet_core::model::ProjectSource::Local { path };
        let project = kernel.projects.add(&ctx, None, source, None).await.unwrap();
        let service = &kernel.worktrees;
        let created = service.create(&ctx, project.id, None, None, None).await;
        let row = created.unwrap().worktree;
        let idle = service.create(&ctx, project.id, None, None, None).await;
        let idle = idle.unwrap().worktree.id;
        let idle = service.recycle(idle, true, false).await.unwrap().worktree;
        let origin = serde_json::json!({"via": "cli", "kind": "reuse"});
        let origin: WorktreeCreation = serde_json::from_value(origin).unwrap();
        let reuse = || {
            let req = crate::worktrees::ReuseRequest {
                project: project.id,
                worktree: Some(idle.id),
                base_ref: None,
                branch: None,
                label: None,
                create_if_none: false,
                force: false,
            };
            service.reuse(&ctx, origin.clone(), req)
        };
        // All branches, with a mark at the one of the folder.
        let refs = "for-each-ref --format=%(HEAD)%(refname)%(objectname) refs/heads";
        let before = git(&idle.path, refs);
        let no_answer = "Fleet could not find out in time";
        let mut held = Vec::new();
        let removal = async {
            // Until no place is free: another test can have one for a moment.
            for at in [0, 1] {
                while held.len() < 4 * at + 4 || look_within((at, 1), || ()).await.is_some() {
                    let (hold, look) = hang();
                    held.push(hold);
                    assert_eq!(look_within((at, 0), look).await, None);
                }
            }
            let refused = reuse().await.unwrap_err().message;
            assert!(refused.starts_with(no_answer), "{refused}");
            assert_eq!(service.get(idle.id).await.unwrap(), idle);
            // After a restart the recovery finds an open reuse, and its sweep hangs, too.
            let op = OperationId::new();
            let mut open = idle.clone();
            open.state = WorktreeState::Creating { op };
            open.created_by = Some(origin.clone());
            let admin = worktree::admin_for_path(&project.mirror_path, &idle.path).await;
            let head = git(&idle.path, "rev-parse HEAD");
            let data = serde_json::json!({
                "old": WorktreeId::new(), "new": idle.id, "path": idle.path, "branch": idle.branch,
                "base_oid": head.trim(), "keep": ["target"], "admin": admin.unwrap(),
            });
            let (kind, running) = (crate::worktrees::reuse::KIND, OperationState::Running);
            let record = ledger::operation(op, kind, None, running, data, Timestamp::now());
            let store = &kernel.deps.store;
            let write = store.write(WriteCmd::UpsertOperation(record.clone()));
            write.await.unwrap();
            service.inner.state.write().set_row(open);
            Box::pin(service.inner.settle_interrupted(idle.id)).await;
            let kept = store.read(move |conn| fleet_store::operations::get(conn, op));
            assert_eq!(kept.await.unwrap().unwrap().data, record.data);
            let state = format!("{:?}", service.get(idle.id).await.unwrap().state);
            assert!(state.contains(no_answer), "{state}");
            assert_eq!(git(&idle.path, refs), before);
            service.remove(row.id, false).await
        };
        let said = tokio::time::timeout(WAIT, removal).await;
        let said = said.expect("a look has no limit or no place").unwrap();
        let said = said.unwrap_or_default();
        assert!(said.starts_with("Fleet could not check if"), "{said}");
        assert!(!row.path.exists());
        // A person replaces the folder by a link while a sweep waits for its place.
        let aside = dir.path().join("aside");
        let pin = fleet_git::reaper::DirectoryPin::open(&idle.path).await.ok();
        let mut sweep = Box::pin(crate::worktrees::reuse::sweep(&idle.path, 10, pin));
        assert!(futures::poll!(&mut sweep).is_pending());
        std::fs::rename(&idle.path, &aside).unwrap();
        std::os::unix::fs::symlink(&aside, &idle.path).unwrap();
        drop(held);
        let refused = sweep.await.unwrap_err().message;
        assert!(refused.contains("the folder was replaced"), "{refused}");
        std::fs::remove_file(&idle.path).unwrap();
        std::fs::rename(&aside, &idle.path).unwrap();
        let free = async { while look_within((0, 1), || ()).await.is_none() {} };
        let free = tokio::time::timeout(WAIT, free).await;
        free.expect("an ended look keeps its place");
        // A slow machine can need more than one try.
        let again = async {
            while let Err(error) = reuse().await {
                assert!(error.message.starts_with(no_answer), "{error}");
            }
        };
        let again = tokio::time::timeout(WAIT, again).await;
        again.expect("no reuse after the hang");
        // The end of a runtime does not wait for a look, so a stop of fleetd does not.
        let (hold, look) = hang();
        let (done, ended) = mpsc::channel();
        std::thread::spawn(move || {
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            let runtime = runtime.enable_time().build().unwrap();
            assert_eq!(runtime.block_on(look_within((0, 1), look)), None);
            drop(runtime);
            done.send(())
        });
        let ended = ended.recv_timeout(WAIT);
        drop(hold);
        ended.expect("the runtime waits for the look");
    }
}

#[cfg(all(test, windows))]
mod win_path_tests {
    use super::*;
    use fleet_core::{
        ProjectId,
        model::{ProjectSource, ProjectState, WorktreeReuse},
    };
    use fleet_protocol::error::ErrorCode;
    use fleet_store::Page;

    #[tokio::test]
    async fn refused_worktree_path_writes_no_database_row() {
        use std::os::windows::ffi::OsStrExt as _;
        let home = crate::test_tempdir::tempdir().unwrap();
        let canon = std::fs::canonicalize(home.path()).unwrap();
        let base_units = canon.as_os_str().encode_wide().count().saturating_sub(4);
        let pad = 194usize.saturating_sub(base_units.saturating_add(118));
        let mut paths = crate::Paths::new(home.path());
        paths.worktrees = home
            .path()
            .join("w".repeat(55))
            .join("w".repeat(55))
            .join("w".repeat(pad));
        assert!(base_units + 117 + pad + 9 > fleet_git::MAX_WIN_GIT_PATH_UNITS);
        let k = crate::Kernel::open(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();

        let src = home.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("README.md"), b"hi\n").unwrap();
        for args in [
            &["init", "-b", "main"][..],
            &["config", "user.email", "t@example.com"],
            &["config", "user.name", "Test"],
            &["add", "."],
            &["commit", "-m", "init"],
        ] {
            k.deps
                .git
                .run(GitCall::new(args.iter().copied()).cwd(&src))
                .await
                .unwrap();
        }

        let pid = ProjectId::new();
        let mirror_path = k.deps.paths.repos.join(format!("{pid}.git"));
        mirror::clone_mirror(&k.deps.git, &src.to_string_lossy(), &mirror_path)
            .await
            .unwrap();
        let project = Project {
            id: pid,
            slug: Slug::parse("demo").unwrap(),
            name: "demo".into(),
            source: ProjectSource::Local { path: src },
            mirror_path,
            default_branch: "main".into(),
            local_repo: None,
            state: ProjectState::Ready,
            created_at: Timestamp::now(),
            rank: None,
            reuse: WorktreeReuse::default(),
        };
        k.deps
            .store
            .write(WriteCmd::UpsertProject(project))
            .await
            .unwrap();

        let key = "refused-create-key";
        let mut ctx = crate::ctx::RequestCtx::internal();
        ctx.meta.idempotency_key = Some(key.into());
        let err = k
            .worktrees
            .create(&ctx, pid, None, None, Some("no-such-base-ref".into()))
            .await
            .unwrap_err();
        assert!(
            err.code == ErrorCode::InvalidRequest && err.message.contains("200"),
            "{err}"
        );
        assert!(
            !k.deps.paths.worktrees.join("demo").exists(),
            "refused path must not create parent directory"
        );

        let rows = k
            .deps
            .store
            .read(move |c| fleet_store::worktrees::list_by_project(c, pid, &Page::default(), false))
            .await
            .unwrap();
        assert!(rows.rows.is_empty(), "expected no worktree rows: {rows:?}");
        let op_key = ledger::ledger_key(KIND_CREATE, &ctx).unwrap();
        assert!(
            ledger::lookup(&k.deps.store, &op_key)
                .await
                .unwrap()
                .is_none()
        );
        let p191 = std::path::PathBuf::from(format!(r"C:\{}", "a".repeat(188)));
        assert_eq!(pick_auto_slug(&p191).unwrap().as_str().len(), 8);
    }
}
