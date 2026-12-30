//! In-place checkout reuse: a durable row swap precedes every destructive reset.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{
    CreationKind, Project, Worktree, WorktreeCreation, WorktreeOrigin, WorktreeState,
};
use fleet_core::{OperationId, ProjectId, Slug, Timestamp, WorktreeId};
use fleet_git::reaper::DirectoryPin;
use fleet_git::reuse::Reset;
use fleet_git::status::check_reset;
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
    // Not stored: a recovery gets the default, which deletes the least.
    #[serde(skip)]
    reset: Reset,
}

/// The top-level paths that a reuse keeps, and that a check for ignored files
/// does not name.
pub(super) fn kept_roots(project: &Project) -> Vec<CompactString> {
    let mut keep = vec![CompactString::from("target")];
    let paths = project.reuse.keep.iter();
    let paths = paths.map(|path| CompactString::from(path.trim_end_matches('/')));
    keep.extend(paths.filter(|path| path != "target"));
    keep
}

fn reset_failed(path: &Path, error: GitError) -> ServiceError {
    let mut error = match error {
        GitError::RemovalRefused(why) => {
            ServiceError::conflict(format!("{why}. Save the files, or let the person decide"))
        }
        error => map_git(error),
    };
    error.message = format!("checkout kept at {}: {}", path.display(), error.message);
    error
}

/// Clears the proved folder `pin` of programs before a reset. No answer in time stops the reuse.
pub(super) async fn sweep(path: &Path, limit: u64, pin: Option<DirectoryPin>) -> ServiceResult<()> {
    #[cfg(windows)] // It has its own limit and its own look at the folder.
    let (_, _, swept) = (limit, pin, Some(fleet_proc::holders::sweep(path).await));
    #[cfg(not(windows))]
    let swept = {
        let end = std::time::Instant::now() + std::time::Duration::from_secs(limit);
        let same = move |now: &Path| DirectoryPin::read(now).is_ok_and(|now| Some(now) == pin);
        let (_may_signal, work) = fleet_proc::holders::sweep(path.to_path_buf(), end, same);
        let swept = super::lifecycle::look_within((1, limit), work).await;
        swept.filter(|_| end.elapsed().is_zero())
    };
    Err(ServiceError::conflict(match swept {
        Some(Ok(())) => return Ok(()),
        Some(Err(e)) => format!("checkout holders in {}: {e}", path.display()),
        None => {
            tracing::warn!(path = %path.display(), limit, "no answer in time: programs in the folder");
            format!(
                "Fleet could not find out in time which programs work in {}. This try deleted \
                 nothing, but programs can have got SIGTERM or SIGKILL. A network disk that does \
                 not answer can be the cause. To try again, reuse this worktree by its name",
                path.display()
            )
        }
    }))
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
            let entry = st.get(id).ok_or_else(|| self.unknown(id))?;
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
    /// the automatic pick skips those and takes the next. A `Failed` row is
    /// taken only if its own reuse did not succeed; [`Self::reuse`] checks its
    /// files. Anything with `force` is taken as it is.
    async fn claim_clean(
        self: &Arc<Self>,
        req: &ReuseRequest,
    ) -> ServiceResult<Option<(Claim, Worktree)>> {
        /// Dirty recycled checkouts the automatic pick passes over at most.
        const MAX_SKIPPED: usize = 8;
        let mut skip = HashSet::new();
        loop {
            let found =
                self.claim_reuse(req.worktree, Some(req.project), req.force, false, &skip)?;
            if req.force && req.worktree.is_none() {
                let path = found.map(|(_, row)| row.path.display().to_string());
                let path = path.as_deref().unwrap_or("no folder");
                return Err(ServiceError::invalid(format!(
                    "a forced reuse needs a named worktree. Without a name it takes the one that \
                     was recycled last: {path}. Nothing changed"
                )));
            }
            let Some((claim, row)) = found else {
                return Ok(None);
            };
            if req.force {
                return Ok(Some((claim, row)));
            }
            if let WorktreeState::Failed { reason } = &row.state {
                // Only `fail_reuse` marks a failed row; each other failure ends it.
                if row.recyclable_since.is_none() {
                    let path = row.path.display();
                    return Err(ServiceError::conflict(format!(
                        "{path} did not fail in a reuse: {reason}. Take another \
                         worktree, or look into this one and let the person decide"
                    )));
                }
                return Ok(Some((claim, row)));
            }
            if row.recyclable_since.is_none() {
                return Err(ServiceError::conflict(format!(
                    "worktree {} was never recycled. Take another one, or recycle it first when \
                     its task is finished: a reuse stops its processes and deletes its ignored files",
                    row.slug
                )));
            }
            let keep = kept_roots(&self.project(req.project).await?);
            let checked = check_reset(&self.deps.git, &row.path, &keep, Reset::Recycled).await;
            let refused = match checked {
                Ok(()) => return Ok(Some((claim, row))),
                Err(GitError::RemovalRefused(why)) => format!(
                    "worktree {} changed since it was recycled; checkout kept at {}: {why}. \
                     Save what is needed, or let the person decide",
                    row.slug,
                    row.path.display()
                ),
                Err(e) => return Err(map_git(e)),
            };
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
            return Err(ServiceError::conflict(refused));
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
                "worktree {} is in use by {} session{}; end them when their work is finished, \
                 or let the person decide",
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
        self.settle_recorded(id, &op).await?;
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
        let pin = DirectoryPin::open(&old.path).await.ok();
        self.prove_reuse_ownership(&project, &old, &admin).await?;
        let keep = kept_roots(&project);
        fleet_git::reuse::preflight_keep(
            &self.deps.git,
            &project.mirror_path,
            &old.path,
            &base_oid,
            &keep,
        )
        .await
        .map_err(map_git)?;
        let reset = match old.state {
            _ if req.force => Reset::Force,
            WorktreeState::Ready => Reset::Recycled,
            _ => Reset::Again,
        };
        if reset == Reset::Again {
            // Before a process is stopped and the row is replaced.
            let checked = check_reset(&self.deps.git, &old.path, &keep, reset).await;
            checked.map_err(|e| reset_failed(&old.path, e))?;
        }
        // A good sweep waits up to 2.5 seconds for programs to end. The rest is for its scans.
        sweep(&old.path, 10, pin).await?;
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
            reset,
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
        self.end_mail(old.id).await;
        self.reset_reuse(&project, row, &intent, &mut op).await
    }

    pub(super) async fn owned_admin(&self, project: &Project, row: &Worktree) -> Option<PathBuf> {
        let path = row.path.clone();
        let link =
            tokio::task::spawn_blocking(move || fleet_git::attach::resolve_link(&path)).await;
        let Ok(fleet_git::attach::CheckoutLink::GitDir(dir)) = link else {
            return None;
        };
        let admin = dir.file_name()?.to_str()?;
        self.prove_reuse_ownership(project, row, admin).await.ok()?;
        Some(fleet_git::worktree::admin_dir(&project.mirror_path, admin))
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
            || tokio::fs::canonicalize(&row.path)
                .await
                .map_err(|_| refuse())?
                != row.path
            || Path::new(admin).components().count() != 1
        {
            return Err(refuse());
        }
        let dotgit = row.path.join(".git");
        if !tokio::fs::symlink_metadata(&dotgit)
            .await
            .map_err(|_| refuse())?
            .file_type()
            .is_file()
        {
            return Err(refuse());
        }
        let mirror = tokio::fs::canonicalize(&project.mirror_path)
            .await
            .map_err(|_| refuse())?;
        let expected = mirror.join("worktrees").join(admin);
        if tokio::fs::canonicalize(&expected)
            .await
            .map_err(|_| refuse())?
            != expected
        {
            return Err(refuse());
        }
        let path = row.path.clone();
        let link = tokio::task::spawn_blocking(move || fleet_git::attach::resolve_link(&path))
            .await
            .map_err(|_| refuse())?;
        if link != fleet_git::attach::CheckoutLink::GitDir(expected.clone()) {
            return Err(refuse());
        }
        let reverse = expected.join("gitdir");
        if !tokio::fs::symlink_metadata(&reverse)
            .await
            .map_err(|_| refuse())?
            .file_type()
            .is_file()
        {
            return Err(refuse());
        }
        let mut options = tokio::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(
            i32::try_from((rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::NOFOLLOW).bits())
                .map_err(|_| refuse())?,
        );
        let file = options.open(reverse).await.map_err(|_| refuse())?;
        let metadata = file.metadata().await.map_err(|_| refuse())?;
        if !metadata.is_file() || metadata.len() >= 16 * 1024 {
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
        if tokio::fs::canonicalize(backlink)
            .await
            .map_err(|_| refuse())?
            != dotgit
        {
            return Err(refuse());
        }
        Ok(())
    }

    async fn reset_reuse(
        self: &Arc<Self>,
        project: &Project,
        row: Worktree,
        intent: &Intent,
        op: &mut Operation,
    ) -> ServiceResult<WorktreeEntry> {
        #[cfg(windows)]
        {
            Box::pin(self.reset_reuse_with_sweeps(
                project,
                row,
                intent,
                op,
                |p| async move { fleet_proc::holders::sweep(&p).await },
                |p| async move { fleet_proc::holders::sweep(&p).await },
            ))
            .await
        }
        #[cfg(not(windows))]
        {
            Box::pin(async {
                let result = async {
                    self.prove_reuse_ownership(project, &row, &intent.admin)
                        .await?;
                    fleet_git::reuse::reset(
                        &self.deps.git,
                        &project.mirror_path,
                        &row.path,
                        &row.branch,
                        &intent.keep,
                        intent.reset,
                    )
                    .await
                    .map_err(|e| reset_failed(&row.path, e))
                }
                .await;
                self.finish_reset_reuse(project, row, op, result).await
            })
            .await
        }
    }

    #[cfg(windows)]
    async fn reset_reuse_with_sweeps<Pre, PreFut, Post, PostFut>(
        self: &Arc<Self>,
        project: &Project,
        row: Worktree,
        intent: &Intent,
        op: &mut Operation,
        pre_sweep: Pre,
        post_sweep: Post,
    ) -> ServiceResult<WorktreeEntry>
    where
        Pre: FnOnce(PathBuf) -> PreFut,
        PreFut: std::future::Future<Output = fleet_proc::Result<()>>,
        Post: FnOnce(PathBuf) -> PostFut,
        PostFut: std::future::Future<Output = fleet_proc::Result<()>>,
    {
        let map_holders = |e| ServiceError::conflict(format!("checkout holders: {e}"));
        let result = async {
            let guard = self.deps.git.lock_repo(&project.mirror_path).await;
            self.prove_reuse_ownership(project, &row, &intent.admin)
                .await?;
            pre_sweep(row.path.clone()).await.map_err(map_holders)?;
            fleet_git::reuse::reset_locked(
                &self.deps.git,
                &guard,
                &row.path,
                &row.branch,
                &intent.keep,
                intent.reset,
            )
            .await
            .map_err(|e| reset_failed(&row.path, e))?;
            post_sweep(row.path.clone()).await.map_err(map_holders)
        }
        .await;
        self.finish_reset_reuse(project, row, op, result).await
    }

    async fn finish_reset_reuse(
        self: &Arc<Self>,
        project: &Project,
        mut row: Worktree,
        op: &mut Operation,
        result: ServiceResult<()>,
    ) -> ServiceResult<WorktreeEntry> {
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
            recyclable_since: Some(op.updated_at),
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
        admin: Result<Option<CompactString>, String>,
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
            let admin = admin.map_err(ServiceError::conflict)?;
            let intent: Intent = serde_json::from_value(op.data.clone())
                .map_err(|_| ServiceError::conflict("reuse intent is invalid"))?;
            if intent.new != row.id
                || intent.path != row.path
                || intent.branch != row.branch
                || admin.as_ref().is_none_or(|admin| admin != intent.admin)
            {
                return Err(ServiceError::conflict(
                    "reuse intent does not match checkout",
                ));
            }
            // The reset needs the absolute registration that Fleet wrote.
            let link = project.mirror_path.join("worktrees").join(&intent.admin);
            let path = row.path.clone();
            let absolute = move || fleet_git::worktree::absolute_links(&link, &path);
            if !tokio::task::spawn_blocking(absolute).await.unwrap_or(false) {
                return Err(ServiceError::conflict(format!(
                    "reuse registration is not absolute; checkout left untouched at {}",
                    row.path.display()
                )));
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
            #[cfg(not(windows))]
            let pin = DirectoryPin::open(&row.path).await.ok();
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
                return Err(ServiceError::conflict(format!(
                    "reuse branch moved since reservation; checkout kept at {}",
                    row.path.display()
                )));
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
            // Before a process is stopped.
            let checked = check_reset(&self.deps.git, &row.path, &intent.keep, intent.reset);
            checked.await.map_err(|e| reset_failed(&row.path, e))?;
            // A restart is a busy time, and a person must repair a wrong refusal here.
            #[cfg(not(windows))]
            sweep(&row.path, 30, pin).await?;
            self.reset_reuse(project, row.clone(), &intent, &mut op)
                .await?;
            Ok::<_, ServiceError>(())
        }
        .await;
        if let Err(error) = recovered {
            // The directory stays: it contains the warm build cache.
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

#[cfg(all(test, windows))]
mod tests {
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::process::CommandExt as _;
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};

    use fleet_core::model::{ProjectSource, ProjectState, WorktreeReuse};
    use fleet_proc::{HolderProcess, ProcError};

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn run_git(dir: &Path, args: &[&str]) -> TestResult<String> {
        let mut cmd = Command::new("git");
        for cfg in [
            "user.name=t",
            "user.email=t@t",
            "commit.gpgsign=false",
            "init.defaultBranch=main",
            "core.hooksPath=nul",
        ] {
            cmd.args(["-c", cfg]);
        }
        let out = cmd
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "nul")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .creation_flags(0x0800_0000)
            .output()?;
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    struct ReuseSetup {
        _base: tempfile::TempDir,
        _lock: crate::server::InstanceLock,
        kernel: Arc<crate::kernel::Kernel>,
        project: Project,
        row: Worktree,
        intent: Intent,
        op: Operation,
    }

    async fn setup_owned_reuse_checkout() -> TestResult<ReuseSetup> {
        let base = crate::test_tempdir::tempdir()?;
        let paths = crate::config::Paths::new(base.path());
        std::fs::create_dir_all(&paths.repos)?;
        std::fs::create_dir_all(&paths.worktrees)?;
        let seed = base.path().join("seed");
        std::fs::create_dir_all(&seed)?;
        run_git(&seed, &["init", "-q", "-b", "main"])?;
        std::fs::write(seed.join("tracked.txt"), "old\n")?;
        run_git(&seed, &["add", "."])?;
        run_git(&seed, &["commit", "-q", "-m", "v1"])?;
        let v1 = run_git(&seed, &["rev-parse", "HEAD"])?;
        std::fs::write(seed.join("tracked.txt"), "new\n")?;
        run_git(&seed, &["add", "."])?;
        run_git(&seed, &["commit", "-q", "-m", "v2"])?;
        let v2 = run_git(&seed, &["rev-parse", "HEAD"])?;
        let mirror = paths.repos.join("demo.git");
        let checkout = paths.worktrees.join("demo").join("wt1");
        std::fs::create_dir_all(checkout.parent().ok_or("p")?)?;
        run_git(
            base.path(),
            &[
                "clone",
                "-q",
                "--bare",
                seed.to_str().ok_or("s")?,
                mirror.to_str().ok_or("m")?,
            ],
        )?;
        run_git(
            &mirror,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "old-branch",
                checkout.to_str().ok_or("c")?,
                &v1,
            ],
        )?;
        run_git(&mirror, &["branch", "--", "new-branch", &v2])?;
        let canonical_mirror = std::fs::canonicalize(&mirror)?;
        let canonical_checkout = std::fs::canonicalize(&checkout)?;
        let admin = CompactString::from(
            std::fs::read_dir(canonical_mirror.join("worktrees"))?
                .next()
                .ok_or("admin")??
                .file_name()
                .to_string_lossy(),
        );
        let (project_id, row_id, op_id, now) = (
            ProjectId::new(),
            WorktreeId::new(),
            OperationId::new(),
            Timestamp::now(),
        );
        let project = Project {
            id: project_id,
            slug: Slug::parse("demo").ok_or("slug")?,
            name: CompactString::from("demo"),
            source: ProjectSource::Local {
                path: canonical_mirror.clone(),
            },
            local_repo: None,
            mirror_path: canonical_mirror,
            default_branch: CompactString::from("main"),
            state: ProjectState::Ready,
            created_at: now,
            rank: None,
            reuse: WorktreeReuse::default(),
        };
        let row = Worktree {
            id: row_id,
            project_id,
            slug: Slug::parse("wt1").ok_or("wt")?,
            branch: CompactString::from("new-branch"),
            base_ref: CompactString::from("main"),
            base_branch: Some(CompactString::from("main")),
            path: canonical_checkout.clone(),
            state: WorktreeState::Creating { op: op_id },
            created_at: now,
            rank: None,
            origin: WorktreeOrigin::Owned,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
            pinned: false,
        };
        let intent = Intent {
            old: WorktreeId::new(),
            new: row_id,
            path: canonical_checkout,
            branch: CompactString::from("new-branch"),
            base_oid: CompactString::from(v2),
            keep: vec![CompactString::from("target")],
            admin: admin.clone(),
            reset: Reset::Recycled,
        };
        let op = ledger::operation(
            op_id,
            KIND,
            None,
            OperationState::Running,
            serde_json::to_value(&intent)?,
            now,
        );
        let lock = crate::server::InstanceLock::acquire(&paths).await?;
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..Default::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await?;
        kernel.worktrees.wait_ready().await?;
        let inner = &kernel.worktrees.inner;
        inner
            .deps
            .store
            .write(WriteCmd::Batch(vec![
                WriteCmd::UpsertProject(project.clone()),
                WriteCmd::UpsertWorktree(row.clone()),
                WriteCmd::UpsertOperation(op.clone()),
            ]))
            .await?;
        inner.state.write().insert(row.clone(), Some(admin));
        Ok(ReuseSetup {
            _base: base,
            _lock: lock,
            kernel,
            project,
            row,
            intent,
            op,
        })
    }

    impl ReuseSetup {
        async fn run_reset<Pre, PreFut, Post, PostFut>(
            &mut self,
            pre: Pre,
            post: Post,
        ) -> ServiceResult<WorktreeEntry>
        where
            Pre: FnOnce(PathBuf) -> PreFut,
            PreFut: std::future::Future<Output = fleet_proc::Result<()>>,
            Post: FnOnce(PathBuf) -> PostFut,
            PostFut: std::future::Future<Output = fleet_proc::Result<()>>,
        {
            self.kernel
                .worktrees
                .inner
                .reset_reuse_with_sweeps(
                    &self.project,
                    self.row.clone(),
                    &self.intent,
                    &mut self.op,
                    pre,
                    post,
                )
                .await
        }

        fn assert_failed_not_ready(&self) -> TestResult {
            assert_eq!(self.op.state, OperationState::Failed);
            let inner = &self.kernel.worktrees.inner;
            let st = inner
                .state
                .read()
                .get(self.row.id)
                .ok_or("missing row")?
                .row
                .state
                .clone();
            assert!(matches!(st, WorktreeState::Failed { .. }), "got {st:?}");
            assert!(self.row.path.is_dir(), "checkout stays intact");
            Ok(())
        }
    }

    #[tokio::test]
    async fn windows_removal_keeps_a_replacement_after_proof() -> TestResult {
        let mut setup = setup_owned_reuse_checkout().await?;
        let svc = &setup.kernel.worktrees;
        setup.row.state = WorktreeState::Ready;
        svc.inner.state.write().set_row(setup.row.clone());
        let (order, waits) = svc.hold_order(setup.project.id).await;
        let kernel = Arc::clone(&setup.kernel);
        let id = setup.row.id;
        let removal = tokio::spawn(async move { kernel.worktrees.remove(id, false).await });
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while !waits() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let path = &setup.row.path;
        let held = path.with_extension("held");
        std::fs::rename(path, &held)?;
        std::fs::create_dir(path)?;
        std::fs::copy(held.join(".git"), path.join(".git"))?;
        std::fs::write(path.join("marker"), "keep")?;
        drop(order);
        assert!(removal.await?.is_err());
        assert_eq!(std::fs::read_to_string(path.join("marker"))?, "keep");
        let state = svc.get(id).await?.state;
        assert!(matches!(state, WorktreeState::Failed { .. }));
        Ok(())
    }

    async fn mirror_lock_held(git: &fleet_git::GitRunner, mirror: &Path, ms: u64) -> bool {
        tokio::time::timeout(std::time::Duration::from_millis(ms), git.lock_repo(mirror))
            .await
            .is_err()
    }

    #[tokio::test]
    async fn windows_open_file_handle_and_locked_sweeps_fail_reset_reuse_closed() -> TestResult {
        let holder = |pid, name: &str| {
            Err(ProcError::HoldersDetected {
                holders: vec![HolderProcess {
                    pid,
                    image: Some(name.to_owned()),
                    reason: None,
                }],
            })
        };

        // 1. Open tracked file handle blocks git switch and settles Failed (never Ready).
        let mut s0 = setup_owned_reuse_checkout().await?;
        let held = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(s0.row.path.join("tracked.txt"))?;
        let res0 = s0
            .run_reset(|_| async { Ok(()) }, |_| async { Ok(()) })
            .await;
        drop(held);
        let Err(err0) = res0 else {
            return Err("open tracked file must fail reset_reuse closed".into());
        };
        assert!(!err0.message.contains("checkout ownership proof failed"));
        assert!(!err0.message.contains("checkout holders:"));
        s0.assert_failed_not_ready()?;

        // 2. Pre-reset holder runs under the held mirror lock and stops reset before git switch.
        let mut s1 = setup_owned_reuse_checkout().await?;
        let post_called = Arc::new(AtomicBool::new(false));
        let post_flag = Arc::clone(&post_called);
        let (git1, mirror1) = (
            s1.kernel.worktrees.inner.deps.git.clone(),
            s1.project.mirror_path.clone(),
        );
        let Err(err1) = s1
            .run_reset(
                {
                    let (g, m) = (git1.clone(), mirror1.clone());
                    move |_| async move {
                        assert!(mirror_lock_held(&g, &m, 25).await);
                        holder(4242, "tool.exe")
                    }
                },
                move |_| async move {
                    post_flag.store(true, Ordering::Release);
                    Ok(())
                },
            )
            .await
        else {
            return Err("pre-reset holder must fail reset_reuse".into());
        };
        assert!(!mirror_lock_held(&git1, &mirror1, 200).await);
        assert!(err1.message.contains("checkout holders:"));
        assert!(!post_called.load(Ordering::Acquire));
        assert_eq!(
            std::fs::read_to_string(s1.row.path.join("tracked.txt"))?.trim(),
            "old"
        );
        s1.assert_failed_not_ready()?;

        // 3. Post-reset holder runs under the held mirror lock and blocks WorktreeState::Ready.
        let mut s2 = setup_owned_reuse_checkout().await?;
        let (git2, mirror2) = (
            s2.kernel.worktrees.inner.deps.git.clone(),
            s2.project.mirror_path.clone(),
        );
        let Err(err2) = s2
            .run_reset(|_| async { Ok(()) }, {
                let (g, m) = (git2.clone(), mirror2.clone());
                move |_| async move {
                    assert!(mirror_lock_held(&g, &m, 25).await);
                    holder(5151, "late.exe")
                }
            })
            .await
        else {
            return Err("post-reset holder must fail reset_reuse".into());
        };
        assert!(!mirror_lock_held(&git2, &mirror2, 200).await);
        assert!(err2.message.contains("checkout holders:"));
        assert_eq!(
            std::fs::read_to_string(s2.row.path.join("tracked.txt"))?.trim(),
            "new"
        );
        s2.assert_failed_not_ready()?;
        Ok(())
    }
}
