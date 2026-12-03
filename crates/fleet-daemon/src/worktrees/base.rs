//! Explicit comparison metadata, independent of the ref used at creation.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, WorktreeId};
use fleet_git::{GitCall, Priority};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::WorktreeBase;
use fleet_store::WriteCmd;

use super::Inner;
use crate::error::{ServiceError, ServiceResult};

impl Inner {
    pub(super) async fn read_base(self: &Arc<Self>, id: WorktreeId) -> ServiceResult<WorktreeBase> {
        self.ready().await?;
        self.base_answer(id)
    }

    fn base_answer(&self, id: WorktreeId) -> ServiceResult<WorktreeBase> {
        let state = self.state.read();
        let entry = state.get(id).ok_or_else(|| ServiceError::not_found(id))?;
        Ok(WorktreeBase {
            worktree: id,
            base_branch: entry.row.base_branch.clone(),
            effective_base: entry.diff_base.as_ref().map(|base| base.reference.clone()),
        })
    }

    pub(super) async fn set_base(
        self: &Arc<Self>,
        id: WorktreeId,
        branch: Option<CompactString>,
    ) -> ServiceResult<WorktreeBase> {
        self.ready().await?;
        let _edit = self.locks.lock(format!("base:{id}")).await;
        let (project, repository) = self.editable_base(id, branch.is_some())?;
        let next = match branch {
            Some(ref branch) => Some(
                normalize_base(&self.deps.git, &repository, branch)
                    .await?
                    .ok_or_else(|| {
                        ServiceError::invalid(format!("unknown base branch or ref {branch:?}"))
                    })?,
            ),
            None => None,
        };
        let default = self.project(project).await?.default_branch;
        let clears_default = match next.as_deref() {
            Some(reference) => {
                is_default_base(&self.deps.git, &repository, reference, &default).await?
            }
            None => false,
        };
        let order = self.order_lock(project).await;
        if self.editable_base(id, branch.is_some())? != (project, repository) {
            return Err(ServiceError::conflict(
                "worktree repository changed; retry setting its base",
            ));
        }
        let current = {
            let state = self.state.read();
            let entry = state.get(id).ok_or_else(|| ServiceError::not_found(id))?;
            // An observed detached HEAD has no current branch. Use the row
            // only before status is known, never as a detached-HEAD fallback.
            let own_branch = entry.status.as_ref().map_or(
                Some(entry.row.branch.as_str()),
                WorktreeStatus::checked_out_branch,
            );
            if let Some(own_branch) = own_branch
                && next.as_deref().is_some_and(|reference| {
                    reference.strip_prefix("refs/heads/") == Some(own_branch)
                })
            {
                return Err(ServiceError::invalid(
                    "a worktree cannot track its own local branch",
                ));
            }
            entry.row.base_branch.clone()
        };
        let next = next.filter(|_| !clears_default);
        if current != next {
            self.deps
                .store
                .write(WriteCmd::SetWorktreeBase {
                    id,
                    base_branch: next.as_ref().map(ToString::to_string),
                })
                .await?;
            let row = {
                let mut state = self.state.write();
                let entry = state
                    .get_mut(id)
                    .ok_or_else(|| ServiceError::not_found(id))?;
                entry.row.base_branch = next;
                entry.row.clone()
            };
            self.deps.bus.publish(EventBody::WorktreeUpserted(row));
            drop(order);
            self.refresh_base(id).await;
        }
        self.base_answer(id)
    }

    fn editable_base(&self, id: WorktreeId, setting: bool) -> ServiceResult<(ProjectId, PathBuf)> {
        let state = self.state.read();
        let entry = state.get(id).ok_or_else(|| ServiceError::not_found(id))?;
        if entry.busy || entry.draining || entry.row.state != WorktreeState::Ready {
            return Err(ServiceError::conflict(
                "set the base when the worktree is ready",
            ));
        }
        if entry.row.origin.is_attached() && entry.attachment.is_none() && setting {
            return Err(ServiceError::conflict(
                "the attached repository is unresolved; refresh the worktree before setting its base",
            ));
        }
        Ok((
            entry.row.project_id,
            entry.attachment.as_ref().map_or_else(
                || self.deps.paths.mirror(entry.row.project_id),
                |a| a.common.clone(),
            ),
        ))
    }
}

/// Only the resolved default ref is redundant. A same-named local branch
/// remains an exact comparison choice when origin supplies the default.
pub(super) async fn is_default_base(
    git: &fleet_git::GitRunner,
    repository: &Path,
    reference: &str,
    default: &str,
) -> ServiceResult<bool> {
    if reference.strip_prefix("refs/remotes/origin/") == Some(default) {
        return Ok(true);
    }
    if reference.strip_prefix("refs/heads/") == Some(default) {
        return Ok(normalize_base(git, repository, default).await?.as_deref() == Some(reference));
    }
    Ok(false)
}

/// Resolve only ref names, never revision expressions that the shared ref
/// scanner cannot track. Git performs its own ref-name and commit validation.
pub(super) async fn normalize_base(
    git: &fleet_git::GitRunner,
    repository: &Path,
    branch: &str,
) -> ServiceResult<Option<CompactString>> {
    let branch = branch.trim();
    if branch.is_empty() || branch.len() > 1024 || branch.starts_with('-') {
        return Err(ServiceError::invalid(
            "base_branch must be a nonempty branch or ref name",
        ));
    }
    let candidates = if branch.starts_with("refs/") {
        vec![branch.to_owned()]
    } else {
        vec![
            format!("refs/remotes/origin/{branch}"),
            format!("refs/heads/{branch}"),
            format!("refs/remotes/{branch}"),
            format!("refs/tags/{branch}"),
        ]
    };
    for reference in candidates {
        let valid = git
            .run(
                GitCall::new(["check-ref-format", reference.as_str()])
                    .git_dir(repository)
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await
            .map_err(super::map_git)?;
        if valid.code != 0 {
            continue;
        }
        // rev-parse alone can DWIM even a refs/-prefixed name through
        // refs/refs/..., so require this exact ref before peeling its commit.
        let exact = git
            .run(
                GitCall::new(["show-ref", "--verify", "--quiet", reference.as_str()])
                    .git_dir(repository)
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await
            .map_err(super::map_git)?;
        if exact.code != 0 {
            continue;
        }
        let commit = format!("{reference}^{{commit}}");
        let present = git
            .run(
                GitCall::new(["rev-parse", "--verify", "--quiet", commit.as_str()])
                    .git_dir(repository)
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await
            .map_err(super::map_git)?;
        if present.code == 0 {
            return Ok(Some(reference.into()));
        }
    }
    Ok(None)
}
