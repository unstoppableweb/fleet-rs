//! In-place checkout reuse: a durable row swap precedes every destructive reset.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{
    CreationKind, Project, Worktree, WorktreeCreation, WorktreeOrigin, WorktreeState,
};
use fleet_core::{OperationId, ProjectId, Slug, Timestamp, WorktreeId};
use fleet_git::{GitCall, GitError, Priority};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::{
    MAX_WORKTREE_HINTS, WorktreeEntry, WorktreeHint, WorktreeHintState, WorktreeHints,
};
use fleet_store::{Operation, OperationState, WriteCmd};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt as _;

use super::{Inner, ReuseRequest, ledger, map_git};
use crate::error::{ServiceError, ServiceResult};

pub(super) const KIND: &str = "worktree.reuse";
/// Most encoded bytes the hints of one `worktree_hints` answer may use: a
/// frame less room for the envelope, so long checkout paths make an
/// incomplete answer, never an oversized frame. Measured in JSON, the larger
/// of the two codecs.
const HINTS_BYTE_BUDGET: usize = fleet_protocol::frame::MAX_FRAME_LEN - 64 * 1024;
/// JSON bytes of one hint besides its path: two 30-character ids, the field
/// names, the longest state, a timestamp, punctuation and the separating
/// comma (about 170), rounded up.
const HINT_FIXED_JSON: usize = 192;
/// Ledger kind of a keyed `recycle_worktree`: a retry must not stop the
/// sessions of whatever task holds the worktree by then.
pub(super) const RECYCLE_KIND: &str = "worktree.recycle";

#[derive(Serialize, Deserialize)]
struct Intent {
    old: WorktreeId,
    new: WorktreeId,
    path: PathBuf,
    branch: CompactString,
    base_oid: CompactString,
    keep: Vec<CompactString>,
    // Retain the registered admin across a crash; discovery alone is not proof.
    admin: CompactString,
}

struct Claim {
    inner: Arc<Inner>,
    id: WorktreeId,
    clear_draining: bool,
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Some(entry) = self.inner.state.write().get_mut(self.id) {
            entry.busy = false;
            if self.clear_draining {
                entry.draining = false;
            }
        }
    }
}

impl Inner {
    /// The current state of the worktree a keyed recycle recorded, if this
    /// key already ran: a replay never drains, stops or changes anything.
    pub(super) async fn replay_recycle(
        self: &Arc<Self>,
        key: &str,
    ) -> ServiceResult<Option<WorktreeEntry>> {
        let Some(op) = ledger::lookup(&self.deps.store, key).await? else {
            return Ok(None);
        };
        let Some(id) = ledger::recorded_id::<WorktreeId>(&op, "worktree") else {
            return Ok(None);
        };
        let st = self.state.read();
        let entry = st.get(id).ok_or_else(|| {
            ServiceError::conflict("the worktree recorded by this recycle is gone")
        })?;
        Ok(Some(WorktreeEntry {
            worktree: entry.row.clone(),
            status: entry.status.clone(),
            pull_request: self.deps.github.pull_request(id),
            diff_provenance: None,
        }))
    }

    /// Records a keyed recycle that changed nothing (see
    /// [`Inner::replay_recycle`]).
    async fn record_recycle(
        &self,
        key: Option<&str>,
        id: WorktreeId,
        recyclable: bool,
    ) -> ServiceResult<()> {
        if let Some(key) = key {
            self.deps
                .store
                .write(recycle_op(key, id, recyclable))
                .await?;
        }
        Ok(())
    }

    pub(super) async fn recycle(
        self: &Arc<Self>,
        id: WorktreeId,
        recyclable: bool,
        force: bool,
        key: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        self.ready().await?;
        let unchanged = {
            let st = self.state.read();
            let entry = st.get(id).ok_or_else(|| ServiceError::not_found(id))?;
            if entry.row.origin.is_attached() {
                return Err(ServiceError::invalid(
                    "attached worktrees cannot be recycled or reused",
                ));
            }
            if entry.row.state != WorktreeState::Ready {
                return Err(ServiceError::conflict("worktree is not ready"));
            }
            entry.row.recyclable_since.is_some() == recyclable
        };
        if unchanged {
            // Nothing to change, but a keyed (possibly forced) call is still
            // recorded: its retry must replay, not stop whatever runs in the
            // worktree by then.
            self.record_recycle(key.as_deref(), id, recyclable).await?;
            return self
                .ready_entry(id)
                .ok_or_else(|| ServiceError::not_found(id));
        }
        let (claim, row) = self
            .claim_reuse(Some(id), None, force, true, &HashSet::new())?
            .ok_or_else(|| ServiceError::not_found(id))?;
        if row.recyclable_since.is_some() == recyclable {
            drop(claim);
            self.record_recycle(key.as_deref(), id, recyclable).await?;
            return self
                .ready_entry(id)
                .ok_or_else(|| ServiceError::not_found(id));
        }
        if recyclable && !force {
            self.refuse_if_dirty(&row).await?;
        }
        let _order = self.order_lock(row.project_id).await;
        let mut row = self
            .state
            .read()
            .get(id)
            .ok_or_else(|| ServiceError::not_found(id))?
            .row
            .clone();
        row.recyclable_since = recyclable.then(Timestamp::now);
        self.preserve_rank(&mut row).await?;
        let mut cmds: Vec<WriteCmd> = key
            .as_deref()
            .map(|key| recycle_op(key, id, recyclable))
            .into_iter()
            .collect();
        cmds.push(WriteCmd::UpsertWorktree(row.clone()));
        self.deps.store.write(WriteCmd::Batch(cmds)).await?;
        let published = {
            let mut state = self.state.write();
            state.set_row(row.clone());
            state.get(row.id).map_or(row, |entry| entry.row.clone())
        };
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(published));
        drop(claim);
        self.ready_entry(id)
            .ok_or_else(|| ServiceError::not_found(id))
    }

    /// Claims the checkout a reuse may reset without `force`: a recycled one
    /// that is still clean. A named worktree that was never recycled is
    /// refused (its holders would be killed and its ignored files deleted on
    /// nobody's say-so), and so is a recycled one that has been edited since;
    /// the automatic pick skips those and takes the next. A `Failed` reuse
    /// row (a retry) and anything with `force` are taken as they are.
    async fn claim_clean(
        self: &Arc<Self>,
        req: &ReuseRequest,
    ) -> ServiceResult<Option<(Claim, Worktree)>> {
        /// Dirty recycled checkouts the automatic pick passes over at most.
        const MAX_SKIPPED: usize = 8;
        let mut skip = HashSet::new();
        loop {
            let Some((claim, row)) =
                self.claim_reuse(req.worktree, Some(req.project), req.force, false, &skip)?
            else {
                return Ok(None);
            };
            if req.force || row.state != WorktreeState::Ready {
                return Ok(Some((claim, row)));
            }
            if row.recyclable_since.is_none() {
                return Err(ServiceError::conflict(format!(
                    "worktree {} was never recycled: recycle it first (its task is finished) or \
                     pass force to reset it, stopping its processes and deleting its ignored files",
                    row.slug
                )));
            }
            let status = fleet_git::status(&self.deps.git, &row.path, Priority::Interactive)
                .await
                .map_err(map_git)?;
            if !status.is_dirty() {
                return Ok(Some((claim, row)));
            }
            if req.worktree.is_none() {
                // Edited since it was recycled: leave it for a person, and
                // after a few of those answer "none recyclable", so the caller
                // falls back to a new worktree instead of failing.
                drop(claim);
                skip.insert(row.id);
                if skip.len() >= MAX_SKIPPED {
                    return Ok(None);
                }
                continue;
            }
            return Err(ServiceError::conflict(format!(
                "worktree {} changed since it was recycled ({} staged, {} unstaged, {} untracked, \
                 {} conflicted); pass force to reset it, deleting those changes",
                row.slug, status.staged, status.unstaged, status.untracked, status.conflicted
            )));
        }
    }

    /// Claim and lease acquisition share this write lock, including cwd leases.
    fn claim_reuse(
        self: &Arc<Self>,
        named: Option<WorktreeId>,
        project: Option<ProjectId>,
        force: bool,
        recycle: bool,
        skip: &HashSet<WorktreeId>,
    ) -> ServiceResult<Option<(Claim, Worktree)>> {
        let mut st = self.state.write();
        let id = if let Some(id) = named {
            id
        } else {
            let project =
                project.ok_or_else(|| ServiceError::internal("reuse project is missing"))?;
            let candidate = st
                .project_entries(project)
                .filter(|e| {
                    e.row.origin == WorktreeOrigin::Owned
                        && e.row.state == WorktreeState::Ready
                        && e.row.recyclable_since.is_some()
                        && !e.busy
                        && !e.draining
                        && e.leases == 0
                        && !skip.contains(&e.row.id)
                })
                .max_by_key(|e| (e.row.recyclable_since, e.row.id))
                .map(|e| e.row.id);
            let Some(id) = candidate else { return Ok(None) };
            id
        };
        let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
        if entry.row.origin.is_attached() {
            return Err(ServiceError::invalid(
                "attached worktrees cannot be recycled or reused",
            ));
        }
        if project.is_some_and(|p| entry.row.project_id != p) {
            return Err(ServiceError::invalid("worktree belongs to another project"));
        }
        let retry = !recycle
            && matches!(entry.row.state, WorktreeState::Failed { .. })
            && entry
                .row
                .created_by
                .as_ref()
                .is_some_and(|c| c.kind == CreationKind::Reuse);
        if entry.row.state != WorktreeState::Ready && !retry {
            return Err(ServiceError::conflict("worktree is not ready"));
        }
        if entry.busy || (entry.draining && !force) {
            return Err(ServiceError::conflict(
                "worktree lifecycle operation already in progress",
            ));
        }
        if entry.leases > 0 {
            return Err(ServiceError::conflict(format!(
                "worktree {} is in use by {} session{}; stop them or use force",
                entry.row.slug,
                entry.leases,
                if entry.leases == 1 { "" } else { "s" }
            )));
        }
        entry.busy = true;
        let clear_draining = !std::mem::replace(&mut entry.draining, true);
        Ok(Some((
            Claim {
                inner: Arc::clone(self),
                id,
                clear_draining,
            },
            entry.row.clone(),
        )))
    }

    pub(super) async fn replay_reuse(
        self: &Arc<Self>,
        key: &str,
    ) -> ServiceResult<Option<WorktreeEntry>> {
        let Some(op) = ledger::lookup(&self.deps.store, key).await? else {
            return Ok(None);
        };
        let Some(id) = ledger::recorded_id::<WorktreeId>(&op, "new")
            .or_else(|| ledger::recorded_id(&op, "worktree"))
        else {
            return Ok(None);
        };
        self.settle_interrupted(id).await;
        if let Some(entry) = self.ready_entry(id) {
            return Ok(Some(entry));
        }
        let reason = self.state.read().get(id).map_or_else(
            || "the worktree recorded by this reuse is gone".to_owned(),
            |e| match &e.row.state {
                WorktreeState::Failed { reason } => reason.clone(),
                _ => "recorded reuse is still in progress".to_owned(),
            },
        );
        Err(ServiceError::conflict(reason))
    }

    pub(super) async fn reuse(
        self: &Arc<Self>,
        key: Option<String>,
        mut origin: WorktreeCreation,
        req: ReuseRequest,
    ) -> ServiceResult<WorktreeEntry> {
        self.ready().await?;
        let _key = match &key {
            Some(key) => Some(self.locks.lock(key.clone()).await),
            None => None,
        };
        if let Some(key) = &key
            && let Some(entry) = self.replay_reuse(key).await?
        {
            return Ok(entry);
        }
        let project = self.ready_project(req.project).await?;
        crate::projects::validate_reuse(&project.reuse)?;
        if let Some(branch) = &req.branch {
            self.check_branch(branch).await?;
            if self.local_branch_exists(&project, branch).await? {
                return Err(map_git(GitError::BranchExists(branch.to_string())));
            }
        }
        let (base_ref, base_branch) = self.resolve_base(&project, req.base_ref.clone()).await?;
        let probe = format!("{base_ref}^{{commit}}");
        let oid = self
            .deps
            .git
            .run(
                GitCall::new(["rev-parse", "--verify", &probe])
                    .git_dir(&project.mirror_path)
                    .priority(Priority::Interactive),
            )
            .await
            .map_err(map_git)?;
        let base_oid = CompactString::from(String::from_utf8_lossy(&oid.stdout).trim());
        let Some((mut claim, mut old)) = self.claim_clean(&req).await? else {
            if !req.create_if_none {
                return Err(ServiceError::new(
                    fleet_protocol::error::ErrorCode::NotFound,
                    format!("no recyclable worktree in project {}", req.project),
                ));
            }
            // The create ledger covers a crash before its result is recorded as reuse.
            origin.kind = CreationKind::Create;
            let entry = self
                .create_with_key_held(
                    key.clone(),
                    origin,
                    req.project,
                    None,
                    req.base_ref,
                    req.branch,
                    req.label,
                    None,
                )
                .await?;
            let now = Timestamp::now();
            let prior = match &key {
                Some(key) => ledger::lookup(&self.deps.store, key).await?,
                None => None,
            };
            let id = prior.as_ref().map_or_else(OperationId::new, |op| op.id);
            let created_at = prior.map_or(now, |op| op.created_at);
            self.deps
                .store
                .write(WriteCmd::UpsertOperation(ledger::operation(
                    id,
                    KIND,
                    key.as_deref(),
                    OperationState::Succeeded,
                    serde_json::json!({"new": entry.worktree.id}),
                    created_at,
                )))
                .await?;
            return Ok(entry);
        };
        let admin = self
            .state
            .read()
            .get(old.id)
            .and_then(|e| e.admin.clone())
            .ok_or_else(|| {
                ServiceError::conflict("worktree has no recorded git admin directory")
            })?;
        self.prove_reuse_ownership(&project, &old, &admin).await?;
        let mut keep = vec![CompactString::from("target")];
        keep.extend(
            project
                .reuse
                .keep
                .iter()
                .map(|path| CompactString::from(path.trim_end_matches('/')))
                .filter(|path| path != "target"),
        );
        fleet_git::reuse::preflight_keep(
            &self.deps.git,
            &project.mirror_path,
            &old.path,
            &base_oid,
            &keep,
        )
        .await
        .map_err(map_git)?;
        fleet_proc::holders::sweep(&old.path)
            .await
            .map_err(|e| ServiceError::conflict(format!("checkout holders: {e}")))?;
        let mut branch = req.branch.clone().unwrap_or_default();
        let mut reserved = false;
        for _ in 0..8 {
            if req.branch.is_none() {
                branch = format!("fleet/{}", Slug::generate()).into();
            }
            match fleet_git::reuse::reserve_branch(
                &self.deps.git,
                &project.mirror_path,
                &branch,
                &base_oid,
            )
            .await
            {
                Ok(()) => {
                    reserved = true;
                    break;
                }
                Err(GitError::BranchExists(_)) if req.branch.is_none() => {}
                Err(e) => return Err(map_git(e)),
            }
        }
        if !reserved {
            return Err(ServiceError::conflict(
                "could not reserve a generated branch; retry",
            ));
        }
        let now = Timestamp::now();
        let op_id = OperationId::new();
        origin.kind = CreationKind::Reuse;
        origin.reused_from = Some(old.id);
        origin.reused_branch = Some(old.branch.clone());
        let mut row = Worktree {
            id: WorktreeId::new(),
            branch: branch.clone(),
            base_ref,
            base_branch,
            state: WorktreeState::Creating { op: op_id },
            created_at: now,
            label: req.label,
            created_by: Some(origin),
            recyclable_since: None,
            group: None,
            // New work: the old task's pin stays behind, like its group.
            pinned: false,
            ..old.clone()
        };
        let intent = Intent {
            old: old.id,
            new: row.id,
            path: old.path.clone(),
            branch,
            base_oid,
            keep,
            admin: admin.clone(),
        };
        let data =
            serde_json::to_value(&intent).map_err(|e| ServiceError::internal(e.to_string()))?;
        let mut op = ledger::operation(
            op_id,
            KIND,
            key.as_deref(),
            OperationState::Running,
            data,
            now,
        );
        let order = self.order_lock(project.id).await;
        self.preserve_rank(&mut old).await?;
        row.rank = old.rank;
        let group_change = self.plan_group_leave(&old);
        // Another checkout may have adopted the reservation; retain its ref if this write fails.
        let mut cmds: Vec<WriteCmd> = group_change
            .as_ref()
            .map(super::groups::GroupChange::command)
            .into_iter()
            .collect();
        cmds.push(WriteCmd::UpsertOperation(op.clone()));
        cmds.push(WriteCmd::DeleteWorktree(old.id));
        cmds.push(WriteCmd::UpsertWorktree(row.clone()));
        self.deps.store.write(WriteCmd::Batch(cmds)).await?;
        {
            let mut st = self.state.write();
            st.remove(old.id);
            st.insert(row.clone(), Some(admin));
            if let Some(entry) = st.get_mut(row.id) {
                entry.busy = true;
                entry.draining = true;
            }
        }
        if let Some(change) = &group_change {
            self.apply_group_change(change);
        }
        claim.id = row.id;
        claim.clear_draining = true;
        self.scheduler.forget(&old.id);
        self.deps.bus.publish(EventBody::WorktreeRemoved {
            id: old.id,
            project: project.id,
        });
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(row.clone()));
        if let Some(change) = &group_change {
            self.publish_group_removals(change);
        }
        drop(order);
        self.reset_reuse(&project, row, &intent, &mut op).await
    }

    async fn prove_reuse_ownership(
        &self,
        project: &Project,
        row: &Worktree,
        admin: &str,
    ) -> ServiceResult<()> {
        let refuse =
            || ServiceError::conflict("checkout ownership proof failed; directory left untouched");
        if row.origin != WorktreeOrigin::Owned
            || !self.owns_dir(project, row).await
            || !super::path_eq(
                &tokio::fs::canonicalize(&row.path)
                    .await
                    .map_err(|_| refuse())?,
                &row.path,
            )
            || Path::new(admin).components().count() != 1
        {
            return Err(refuse());
        }
        let dotgit = row.path.join(".git");
        let dotgit_meta = tokio::fs::symlink_metadata(&dotgit)
            .await
            .map_err(|_| refuse())?;
        if !is_regular_non_reparse_file(&dotgit_meta) {
            return Err(refuse());
        }
        let mirror = tokio::fs::canonicalize(&project.mirror_path)
            .await
            .map_err(|_| refuse())?;
        let expected = mirror.join("worktrees").join(admin);
        if !super::path_eq(
            &tokio::fs::canonicalize(&expected)
                .await
                .map_err(|_| refuse())?,
            &expected,
        ) {
            return Err(refuse());
        }
        let path = row.path.clone();
        let link = tokio::task::spawn_blocking(move || fleet_git::attach::resolve_link(&path))
            .await
            .map_err(|_| refuse())?;
        let fleet_git::attach::CheckoutLink::GitDir(resolved) = link else {
            return Err(refuse());
        };
        if !super::same_dir_identity_async(&resolved, &expected).await {
            return Err(refuse());
        }
        let reverse = expected.join("gitdir");
        let reverse_meta = tokio::fs::symlink_metadata(&reverse)
            .await
            .map_err(|_| refuse())?;
        if !is_regular_non_reparse_file(&reverse_meta) {
            return Err(refuse());
        }
        #[cfg(windows)]
        let file = {
            let reverse_path = reverse.clone();
            let std_file =
                tokio::task::spawn_blocking(move || open_gitdir_no_follow(&reverse_path))
                    .await
                    .map_err(|_| refuse())?
                    .map_err(|_| refuse())?;
            tokio::fs::File::from_std(std_file)
        };
        #[cfg(not(windows))]
        let file = {
            let mut options = tokio::fs::OpenOptions::new();
            options.read(true);
            #[cfg(unix)]
            options.custom_flags(
                i32::try_from((rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::NOFOLLOW).bits())
                    .map_err(|_| refuse())?,
            );
            options.open(&reverse).await.map_err(|_| refuse())?
        };
        let metadata = file.metadata().await.map_err(|_| refuse())?;
        if !is_regular_non_reparse_file(&metadata) || metadata.len() >= 16 * 1024 {
            return Err(refuse());
        }
        let mut bytes = Vec::new();
        file.take(16 * 1024)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| refuse())?;
        if bytes.len() == 16 * 1024 {
            return Err(refuse());
        }
        let backlink = String::from_utf8(bytes).map_err(|_| refuse())?;
        let backlink = Path::new(backlink.trim());
        let backlink = if backlink.is_absolute() {
            backlink.to_owned()
        } else {
            expected.join(backlink)
        };
        let canonical_backlink = tokio::fs::canonicalize(backlink)
            .await
            .map_err(|_| refuse())?;
        if !verify_backlink(&canonical_backlink, &dotgit).await {
            return Err(refuse());
        }
        Ok(())
    }

    async fn reset_reuse(
        self: &Arc<Self>,
        project: &Project,
        mut row: Worktree,
        intent: &Intent,
        op: &mut Operation,
    ) -> ServiceResult<WorktreeEntry> {
        let result = async {
            self.prove_reuse_ownership(project, &row, &intent.admin)
                .await?;
            fleet_git::reuse::reset(
                &self.deps.git,
                &project.mirror_path,
                &row.path,
                &row.branch,
                &intent.keep,
            )
            .await
            .map_err(map_git)
        }
        .await;
        if let Err(error) = result {
            self.fail_reuse(&row, op, &error).await;
            return Err(error);
        }
        row.state = WorktreeState::Ready;
        op.state = OperationState::Succeeded;
        op.updated_at = Timestamp::now();
        let order = self.order_lock(row.project_id).await;
        self.preserve_rank(&mut row).await?;
        if let Err(error) = self
            .deps
            .store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertOperation(op.clone()),
                WriteCmd::UpsertWorktree(row.clone()),
            ]))
            .await
        {
            drop(order);
            let error = ServiceError::from(error);
            self.fail_reuse(&row, op, &error).await;
            return Err(error);
        }
        let published = {
            let mut state = self.state.write();
            state.set_row(row.clone());
            state
                .get(row.id)
                .map_or_else(|| row.clone(), |entry| entry.row.clone())
        };
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(published.clone()));
        drop(order);
        self.ensure_watcher(project).await;
        self.ensure_project_diff_base_for_id(project.id, row.id, &project.mirror_path)
            .await;
        self.scheduler
            .mark_dirty(row.id, row.path.clone(), Priority::Visible);
        let worktree = self
            .state
            .read()
            .get(published.id)
            .map_or(published, |entry| entry.row.clone());
        Ok(WorktreeEntry {
            pull_request: self.deps.github.pull_request(worktree.id),
            diff_provenance: None,
            worktree,
            status: None,
        })
    }

    async fn fail_reuse(&self, row: &Worktree, op: &mut Operation, error: &ServiceError) {
        op.state = OperationState::Failed;
        op.updated_at = Timestamp::now();
        let mut row = Worktree {
            state: WorktreeState::Failed {
                reason: error.message.clone(),
            },
            ..row.clone()
        };
        let _order = self.order_lock(row.project_id).await;
        if let Err(e) = self.preserve_rank(&mut row).await {
            tracing::error!(error = %e, "could not preserve failed reuse rank");
            return;
        }
        if let Err(e) = self
            .deps
            .store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertOperation(op.clone()),
                WriteCmd::UpsertWorktree(row.clone()),
            ]))
            .await
        {
            // Settle it in memory regardless, as before: see `mark_failed`.
            tracing::error!(error = %e, "could not persist reuse failure");
        }
        let published = {
            let mut state = self.state.write();
            state.set_row(row.clone());
            state.get(row.id).map_or(row, |entry| entry.row.clone())
        };
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(published));
    }

    pub(super) async fn recover_reuse(
        self: &Arc<Self>,
        project: &Project,
        row: Worktree,
        admin: Option<CompactString>,
    ) {
        let WorktreeState::Creating { op: op_id } = row.state else {
            return;
        };
        let mut op = match self
            .deps
            .store
            .read(move |conn| fleet_store::operations::get(conn, op_id))
            .await
        {
            Ok(Some(op)) if op.kind == KIND => op,
            other => {
                let reason = match other {
                    Err(e) => format!("cannot read reuse intent: {e}"),
                    _ => "reuse intent is missing or invalid".to_owned(),
                };
                self.mark_failed(&row, reason).await;
                return;
            }
        };
        let recovered = async {
            let intent: Intent = serde_json::from_value(op.data.clone())
                .map_err(|_| ServiceError::conflict("reuse intent is invalid"))?;
            if intent.new != row.id
                || !super::path_eq(&intent.path, &row.path)
                || intent.branch != row.branch
                || admin.as_ref().is_none_or(|admin| admin != intent.admin)
            {
                return Err(ServiceError::conflict(
                    "reuse intent does not match checkout",
                ));
            }
            crate::projects::validate_reuse(&fleet_core::model::WorktreeReuse {
                warm_pool: None,
                keep: intent
                    .keep
                    .iter()
                    .filter(|path| path.as_str() != "target")
                    .cloned()
                    .collect(),
            })?;
            if !intent.keep.iter().any(|path| path == "target") {
                return Err(ServiceError::conflict("reuse intent does not keep target"));
            }
            self.prove_reuse_ownership(project, &row, &intent.admin)
                .await?;
            let reference = format!("refs/heads/{}", intent.branch);
            let oid = self
                .deps
                .git
                .run(
                    GitCall::new(["rev-parse", "--verify", &reference])
                        .git_dir(&project.mirror_path),
                )
                .await
                .map_err(map_git)?;
            if String::from_utf8_lossy(&oid.stdout).trim() != intent.base_oid {
                return Err(ServiceError::conflict(
                    "reuse branch moved since reservation",
                ));
            }
            fleet_git::reuse::preflight_keep(
                &self.deps.git,
                &project.mirror_path,
                &row.path,
                &intent.base_oid,
                &intent.keep,
            )
            .await
            .map_err(map_git)?;
            fleet_proc::holders::sweep(&row.path)
                .await
                .map_err(|e| ServiceError::conflict(e.to_string()))?;
            self.reset_reuse(project, row.clone(), &intent, &mut op)
                .await?;
            Ok::<_, ServiceError>(())
        }
        .await;
        if let Err(error) = recovered {
            // Never discard_partial: the directory contains the warm build cache.
            if !self
                .state
                .read()
                .get(row.id)
                .is_some_and(|e| matches!(e.row.state, WorktreeState::Failed { .. }))
            {
                self.fail_reuse(&row, &mut op, &error).await;
            }
        }
    }

    pub(super) async fn reuse_hints(
        &self,
        project: Option<ProjectId>,
    ) -> ServiceResult<WorktreeHints> {
        let pools = self
            .deps
            .store
            .read(move |conn| {
                let mut out = HashMap::new();
                let mut after = None;
                loop {
                    let page = fleet_store::projects::list(
                        conn,
                        &fleet_store::Page {
                            after,
                            limit: fleet_store::MAX_PAGE_LIMIT,
                        },
                    )?;
                    for p in page.rows {
                        if project.is_none_or(|id| id == p.id) {
                            out.insert(p.id, p.reuse.warm_pool);
                        }
                    }
                    match page.next {
                        Some(cursor) => after = Some(cursor),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await?;
        let root = self.owned_root.clone();
        let st = self.state.read();
        let mut complete = *self.ready.borrow()
            && self
                .index_complete
                .load(std::sync::atomic::Ordering::Acquire);
        let mut worktrees = Vec::new();
        let mut budget = HINTS_BYTE_BUDGET;
        let mut recyclable: HashMap<ProjectId, Vec<(Timestamp, WorktreeId)>> = HashMap::new();
        for e in st.iter().filter(|e| {
            e.row.origin == WorktreeOrigin::Owned && project.is_none_or(|id| id == e.row.project_id)
        }) {
            let state = if e.busy
                || e.draining
                || matches!(
                    e.row.state,
                    WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
                ) {
                WorktreeHintState::Busy
            } else if matches!(e.row.state, WorktreeState::Failed { .. }) {
                WorktreeHintState::Failed
            } else if e.row.state == WorktreeState::Ready && e.row.recyclable_since.is_some() {
                if let Some(since) = e.row.recyclable_since {
                    recyclable
                        .entry(e.row.project_id)
                        .or_default()
                        .push((since, e.row.id));
                }
                WorktreeHintState::Recyclable
            } else {
                WorktreeHintState::Live
            };
            if worktrees.len() == MAX_WORKTREE_HINTS {
                complete = false;
                continue;
            }
            let hint = WorktreeHint {
                id: e.row.id,
                project: e.row.project_id,
                path: e.row.path.clone(),
                state,
                recyclable_since: (state == WorktreeHintState::Recyclable)
                    .then_some(e.row.recyclable_since)
                    .flatten(),
            };
            let size = hint_json_len(&hint.path);
            if size > budget {
                complete = false;
                continue;
            }
            budget -= size;
            worktrees.push(hint);
        }
        drop(st);
        let mut surplus = HashSet::new();
        for (project, mut rows) in recyclable {
            if let Some(Some(pool)) = pools.get(&project) {
                rows.sort_unstable_by(|a, b| b.cmp(a));
                surplus.extend(rows.into_iter().skip(*pool as usize).map(|(_, id)| id));
            }
        }
        for hint in &mut worktrees {
            if surplus.contains(&hint.id) {
                hint.state = WorktreeHintState::Surplus;
            }
        }
        Ok(WorktreeHints {
            root,
            complete,
            observed_at: Timestamp::now(),
            worktrees,
        })
    }
}

/// The ledger row of a keyed recycle.
fn recycle_op(key: &str, id: WorktreeId, recyclable: bool) -> WriteCmd {
    WriteCmd::UpsertOperation(ledger::operation(
        OperationId::new(),
        RECYCLE_KIND,
        Some(key),
        OperationState::Succeeded,
        serde_json::json!({ "worktree": id, "recyclable": recyclable }),
        Timestamp::now(),
    ))
}

/// Upper bound of one hint's JSON length, computed without encoding it (the
/// hints are built under the index read lock): the path as a JSON string,
/// escaped, plus [`HINT_FIXED_JSON`]. A path that is not UTF-8 is encoded
/// lossily, never longer than six bytes per input byte.
fn hint_json_len(path: &Path) -> usize {
    let escaped: usize = match path.to_str() {
        Some(text) => text
            .chars()
            .map(|c| match c {
                '"' | '\\' => 2,
                c if u32::from(c) < 0x20 => 6,
                c => c.len_utf8(),
            })
            .sum(),
        None => path.as_os_str().len().saturating_mul(6),
    };
    escaped.saturating_add(2 + HINT_FIXED_JSON)
}

async fn verify_backlink(canonical_backlink: &Path, dotgit: &Path) -> bool {
    let same_file = super::same_file_identity_async(canonical_backlink, dotgit).await;
    verify_backlink_with(canonical_backlink, dotgit, |_, _| same_file)
}

fn verify_backlink_with(
    canonical_backlink: &Path,
    dotgit: &Path,
    same_file: impl FnOnce(&Path, &Path) -> bool,
) -> bool {
    super::path_eq(canonical_backlink, dotgit) && same_file(canonical_backlink, dotgit)
}

#[cfg(windows)]
fn open_gitdir_no_follow(reverse: &Path) -> std::io::Result<std::fs::File> {
    fleet_core::win_fs::open_file_walk_no_follow(
        reverse,
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
    )
}

fn is_regular_non_reparse_file(meta: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        if (meta.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return false;
        }
    }
    meta.file_type().is_file()
}

#[cfg(all(test, windows))]
mod windows_tests {
    use fleet_core::model::{ProjectSource, ProjectState, WorktreeReuse};

    use super::super::windows_tests::{open_test_kernel, toggle_ascii_case, verbatim_form};
    use super::*;

    fn test_project(home: &Path, project_id: ProjectId, slug: Slug) -> Project {
        Project {
            id: project_id,
            slug,
            name: "Alpha".into(),
            source: ProjectSource::Local {
                path: home.join("origin"),
            },
            default_branch: "main".into(),
            mirror_path: home.join("mirrors").join(format!("{project_id}.git")),
            local_repo: None,
            state: ProjectState::Ready,
            created_at: Timestamp(1),
            rank: None,
            reuse: WorktreeReuse::default(),
        }
    }

    fn test_row(project_id: ProjectId, slug: Slug, path: PathBuf) -> Worktree {
        Worktree {
            pinned: false,
            base_branch: None,
            id: WorktreeId::new(),
            project_id,
            slug,
            branch: "fleet/reuse".into(),
            base_ref: "refs/heads/main".into(),
            path,
            state: WorktreeState::Ready,
            created_at: Timestamp(1),
            origin: WorktreeOrigin::Owned,
            label: None,
            rank: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        }
    }

    #[tokio::test]
    async fn prove_reuse_ownership_matches_case_and_verbatim_and_rejects_junctions() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("fleet-home");
        let kernel = open_test_kernel(&home).await;
        let inner = &kernel.worktrees.inner;

        let project_id = ProjectId::new();
        let project_slug = Slug::parse("alpha").unwrap();
        let wt_slug = Slug::parse("beta").unwrap();
        let project = test_project(&home, project_id, project_slug.clone());

        let checkout = inner
            .owned_root
            .join(project_slug.as_str())
            .join(wt_slug.as_str());
        let admin_name = "beta-admin";
        let admin_dir = project.mirror_path.join("worktrees").join(admin_name);
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(&admin_dir).unwrap();

        let plain_admin = fleet_core::win_fs::strip_verbatim(&admin_dir.to_string_lossy());
        let plain_dotgit =
            fleet_core::win_fs::strip_verbatim(&checkout.join(".git").to_string_lossy());
        std::fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", plain_admin.replace('\\', "/")),
        )
        .unwrap();
        std::fs::write(
            admin_dir.join("gitdir"),
            format!("{}\n", plain_dotgit.replace('\\', "/")),
        )
        .unwrap();

        let row_case = test_row(project_id, wt_slug.clone(), toggle_ascii_case(&checkout));
        inner
            .prove_reuse_ownership(&project, &row_case, admin_name)
            .await
            .expect("case and separator variant passes ownership proof");

        let row_verbatim = test_row(project_id, wt_slug, verbatim_form(&checkout));
        inner
            .prove_reuse_ownership(&project, &row_verbatim, admin_name)
            .await
            .expect("verbatim variant passes ownership proof");

        // Replace expected/gitdir with an NTFS junction: must be refused.
        let outside = tmp.path().join("outside-target");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::remove_file(admin_dir.join("gitdir")).unwrap();
        crate::win_fs::create_test_junction(&admin_dir.join("gitdir"), &outside);
        assert!(
            inner
                .prove_reuse_ownership(&project, &row_case, admin_name)
                .await
                .is_err()
        );
        std::fs::remove_dir(admin_dir.join("gitdir")).unwrap();
        std::fs::write(
            admin_dir.join("gitdir"),
            format!("{}\n", plain_dotgit.replace('\\', "/")),
        )
        .unwrap();

        // Replace .git with an NTFS junction: must be refused.
        std::fs::remove_file(checkout.join(".git")).unwrap();
        crate::win_fs::create_test_junction(&checkout.join(".git"), &outside);
        assert!(
            inner
                .prove_reuse_ownership(&project, &row_case, admin_name)
                .await
                .is_err()
        );
        std::fs::remove_dir(checkout.join(".git")).unwrap();

        // Replace mirror/worktrees/<admin> with an NTFS junction pointing to a valid dir: refused.
        std::fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", plain_admin.replace('\\', "/")),
        )
        .unwrap();
        std::fs::write(
            outside.join("gitdir"),
            format!("{}\n", plain_dotgit.replace('\\', "/")),
        )
        .unwrap();
        std::fs::remove_dir_all(&admin_dir).unwrap();
        crate::win_fs::create_test_junction(&admin_dir, &outside);
        assert!(
            inner
                .prove_reuse_ownership(&project, &row_case, admin_name)
                .await
                .is_err()
        );
        // Direct no-follow open rejects traversing a junction ancestor even to a real file.
        let direct_err = open_gitdir_no_follow(&admin_dir.join("gitdir")).unwrap_err();
        assert_eq!(direct_err.kind(), std::io::ErrorKind::PermissionDenied);
        assert!(open_gitdir_no_follow(&outside.join("gitdir")).is_ok());
        std::fs::remove_dir(&admin_dir).unwrap();

        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn verify_backlink_refuses_distinct_case_only_dotgit() {
        use super::super::identity::{WindowsAuthority, WindowsDirId, same_dir_identity_with};
        use super::super::windows_tests::try_enable_case_sensitive;

        let loc = |fid: u128| -> WindowsDirId { (WindowsAuthority::Local, (19u64, fid)) };
        let lookup = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Alpha\.git" | r"\\?\c:\cs\Alpha\.git" | r"C:\other\.git") => Ok(loc(10)),
            Some(r"C:\cs\alpha\.git") => Ok(loc(20)),
            _ => Err(std::io::ErrorKind::NotFound.into()),
        };

        assert!(!verify_backlink_with(
            Path::new(r"C:\cs\alpha\.git"),
            Path::new(r"C:\cs\Alpha\.git"),
            |a, b| same_dir_identity_with(a, b, lookup),
        ));
        assert!(!verify_backlink_with(
            Path::new(r"C:\other\.git"),
            Path::new(r"C:\cs\Alpha\.git"),
            |a, b| same_dir_identity_with(a, b, lookup),
        ));
        assert!(verify_backlink_with(
            Path::new(r"\\?\c:\cs\Alpha\.git"),
            Path::new(r"C:\cs\Alpha\.git"),
            |a, b| same_dir_identity_with(a, b, lookup),
        ));

        let tmp = tempfile::tempdir().unwrap();
        let cs_dir = tmp.path().join("cs-backlink");
        std::fs::create_dir(&cs_dir).unwrap();
        if try_enable_case_sensitive(&cs_dir) {
            let lower_wt = cs_dir.join("beta");
            let upper_wt = cs_dir.join("Beta");
            std::fs::create_dir(&lower_wt).unwrap();
            std::fs::create_dir(&upper_wt).unwrap();
            let lower_dotgit = lower_wt.join(".git");
            let upper_dotgit = upper_wt.join(".git");
            std::fs::write(&lower_dotgit, "gitdir: /a\n").unwrap();
            std::fs::write(&upper_dotgit, "gitdir: /b\n").unwrap();

            assert!(!verify_backlink(&upper_dotgit, &lower_dotgit).await);
            assert!(verify_backlink(&lower_dotgit, &lower_dotgit).await);
        }
    }
}
