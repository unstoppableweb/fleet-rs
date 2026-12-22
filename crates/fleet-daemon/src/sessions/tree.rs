//! Tree scope for stop and interrupt (ARCHITECTURE §9 "Deep nesting").
//!
//! Stopping is **per session** by default: nothing in the daemon stops, parks
//! or interrupts a session's children as a side effect of acting on the
//! session itself. A tree stop/interrupt is a separate, explicit request
//! (`scope: Tree`):
//!
//! - the subtree is found by walking the store's `parent_id` index level by
//!   level (`sessions::descendants`): O(subtree), iterative, no recursion,
//!   capped at [`MAX_TREE`] sessions;
//! - the named session goes first (so it can start nothing new), then its
//!   descendants, with at most [`TREE_CONCURRENCY`] in flight;
//! - a descendant is told why before it goes: a stopped one gets an
//!   `ancestor_stopped` notice, an interrupted one `ancestor_interrupted`;
//! - a stop re-walks the tree for sessions created while it was running
//!   (up to [`MAX_ROUNDS`] times) so a busy grandchild cannot spawn a
//!   straggler past it.

use std::collections::HashSet;
use std::sync::Arc;

use fleet_core::SessionId;
use fleet_harness::CloseMode;
use fleet_store::sessions::{self, TreeNode};
use futures::stream::{self, StreamExt as _};

use super::actor::{CallError, ClosePolicy, Command};
use super::env::Env;
use crate::error::{ServiceError, ServiceResult};

/// Largest subtree a tree operation accepts.
pub(super) const MAX_TREE: usize = 8192;
/// Descendants stopped/interrupted at once.
pub(super) const TREE_CONCURRENCY: usize = 16;
/// Re-walks of the tree for sessions that appeared during a stop.
const MAX_ROUNDS: usize = 4;

pub(super) struct TreeStop {
    tree: SessionId,
    ids: Vec<SessionId>,
}

impl TreeStop {
    fn new(tree: SessionId, root: SessionId, nodes: &[TreeNode]) -> Self {
        Self {
            tree,
            ids: std::iter::once(root)
                .chain(nodes.iter().map(|node| node.id))
                .collect(),
        }
    }

    pub(super) fn announce(&self, env: &Env) {
        if let Some(hooks) = env.hooks() {
            hooks.tree_stopping(self.tree, &self.ids);
        }
    }
}

impl Env {
    /// Descendants of `root`; `NotFound` if `root` does not exist.
    pub(super) async fn subtree(&self, root: SessionId) -> ServiceResult<Vec<TreeNode>> {
        let found = self
            .store()
            .read(move |conn| {
                if sessions::get(conn, root)?.is_none() {
                    return Ok(None);
                }
                sessions::descendants(conn, root, MAX_TREE).map(Some)
            })
            .await?
            .ok_or_else(|| ServiceError::not_found(root))?;
        let (nodes, truncated) = found;
        if truncated {
            return Err(ServiceError::exhausted(
                format!("the session tree has more than {MAX_TREE} descendants"),
                0,
            ));
        }
        Ok(nodes)
    }

    /// Stops `root` and every descendant (`scope: Tree`).
    pub(super) async fn stop_tree(
        self: &Arc<Self>,
        root: SessionId,
    ) -> ServiceResult<Vec<(SessionId, Option<crate::attachments::StopCutoff>)>> {
        self.check_open()?;
        let mut nodes = self.subtree(root).await?;
        let tree = self.get_session(root).await?.root;
        let stopping = Arc::new(TreeStop::new(tree, root, &nodes));
        let root_outcome = self
            .close_session(
                root,
                CloseMode::Stop,
                ClosePolicy::Stop,
                false,
                Some(stopping),
                None,
                None,
            )
            .await?;
        let mut stopped = vec![(root, root_outcome.stop_cutoff)];
        let mut attempted: HashSet<SessionId> = HashSet::new();
        let mut failures: Vec<ServiceError> = Vec::new();
        for _ in 0..MAX_ROUNDS {
            let victims: Vec<SessionId> = nodes
                .iter()
                .filter(|n| attempted.insert(n.id))
                .map(|n| n.id)
                .collect();
            if victims.is_empty() {
                break;
            }
            let env = Arc::clone(self);
            let results: Vec<(
                SessionId,
                ServiceResult<Option<crate::attachments::StopCutoff>>,
            )> = stream::iter(victims)
                .map(|id| {
                    let env = Arc::clone(&env);
                    async move { (id, env.stop_as_descendant(id).await) }
                })
                .buffer_unordered(TREE_CONCURRENCY)
                .collect()
                .await;
            for (id, result) in results {
                match result {
                    Ok(cutoff) => stopped.push((id, cutoff)),
                    Err(error) => failures.push(error),
                }
            }
            // Sessions a still-running descendant created meanwhile.
            nodes = match self.subtree(root).await {
                Ok(nodes) => nodes,
                Err(error) => {
                    self.discard_stopped_uploads(stopped).await;
                    return Err(error);
                }
            };
            TreeStop::new(tree, root, &nodes).announce(self);
        }
        match failures.into_iter().next() {
            None => Ok(stopped),
            Some(first) => {
                self.discard_stopped_uploads(stopped).await;
                Err(ServiceError::new(
                    first.code,
                    format!("a descendant could not be stopped: {}", first.message),
                ))
            }
        }
    }

    async fn discard_stopped_uploads(
        &self,
        stopped: Vec<(SessionId, Option<crate::attachments::StopCutoff>)>,
    ) {
        for (id, cutoff) in stopped {
            match cutoff {
                Some(cutoff) => self.attachments.discard_staged_up_to(id, cutoff).await,
                None => self.attachments.discard_staged(id).await,
            }
        }
    }

    /// Interrupts the running turns of `root` and its descendants
    /// (`scope: Tree`). `Conflict` only if nothing in the tree was running.
    pub(super) async fn interrupt_tree(self: &Arc<Self>, root: SessionId) -> ServiceResult<()> {
        self.check_open()?;
        let nodes = self.subtree(root).await?;
        let targets: Vec<(SessionId, bool)> = std::iter::once((root, false))
            .chain(nodes.iter().map(|n| (n.id, true)))
            .collect();
        let results: Vec<ServiceResult<bool>> = stream::iter(targets)
            .map(|(id, ancestor)| {
                let env = Arc::clone(self);
                async move { env.interrupt_if_running(id, ancestor).await }
            })
            .buffer_unordered(TREE_CONCURRENCY)
            .collect()
            .await;
        let mut interrupted = 0usize;
        let mut first_error = None;
        for result in results {
            match result {
                Ok(true) => interrupted += 1,
                Ok(false) => {}
                Err(e) => first_error = first_error.or(Some(e)),
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }
        if interrupted == 0 {
            return Err(ServiceError::conflict(
                "no turn is running in this session tree",
            ));
        }
        Ok(())
    }

    /// Interrupts `id` if it is live and busy; `false` if there was nothing
    /// to interrupt.
    async fn interrupt_if_running(&self, id: SessionId, ancestor: bool) -> ServiceResult<bool> {
        let Some(live) = self.index.live(id) else {
            return Ok(false);
        };
        match live
            .call(|reply| Command::Interrupt { reply, ancestor })
            .await
        {
            Ok(()) => Ok(true),
            // `Reopen` is only ever the answer to `StartTurn`.
            Err(CallError::Gone | CallError::Reopen) => Ok(false),
            // "no turn is running": it finished first. Fine.
            Err(CallError::Rejected(e) | CallError::Busy(e))
                if e.code == fleet_protocol::ErrorCode::Conflict =>
            {
                Ok(false)
            }
            Err(CallError::Rejected(e) | CallError::Busy(e)) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::SessionState;
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::StopScope;

    #[tokio::test]
    async fn stop_scope_tree_cuts_off_and_discards_descendant_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open(
            crate::Paths::new(dir.path().join("home")),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();

        let mut root_row = super::super::tabs::tests::row();
        root_row.state = SessionState::Parked;
        let root_id = root_row.id;
        let mut child_row = super::super::tabs::tests::row();
        child_row.state = SessionState::Parked;
        child_row.parent = Some(root_id);
        child_row.root = root_id;
        child_row.project_id = root_row.project_id;
        let child_id = child_row.id;

        let store = kernel.sessions.env.store();
        for row in [root_row, child_row] {
            store
                .write(fleet_store::WriteCmd::UpsertSession(row))
                .await
                .unwrap();
        }
        let root_up = kernel
            .attachments
            .stage_for_test(root_id, "root.txt".into(), b"r".to_vec())
            .await
            .unwrap();
        let child_up = kernel
            .attachments
            .stage_for_test(child_id, "child.txt".into(), b"c".to_vec())
            .await
            .unwrap();
        let pre_stop = kernel.attachments.admit_upload(child_id);

        let ctx = crate::ctx::RequestCtx::internal();
        let req = fleet_protocol::RequestBody::StopSession {
            id: root_id,
            scope: StopScope::Tree,
        };
        kernel.handle(&ctx, req).await.unwrap();

        assert!(!root_up.path.exists() && !child_up.path.exists());
        let err = kernel
            .attachments
            .stage_with_ticket_for_test(pre_stop, "late-pre.txt".into(), b"x".to_vec())
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Conflict);
        assert!(
            !kernel
                .attachments
                .session_dir(child_id)
                .join("staged")
                .exists()
        );
        kernel.shutdown().await;
    }
}
