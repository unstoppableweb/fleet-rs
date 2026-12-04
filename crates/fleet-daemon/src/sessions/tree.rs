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
use crate::reach::LifecycleCheck;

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

    pub(super) async fn apply(
        &self,
        env: &Env,
        check: &LifecycleCheck,
        announce: bool,
        admit: &(dyn Fn() -> ServiceResult<()> + Sync),
    ) -> ServiceResult<()> {
        let auth = check.targets(&self.ids).await?;
        match env.hooks() {
            Some(hooks) => {
                hooks.tree_stopping(self.tree, &self.ids, auth.as_ref(), announce, admit)
            }
            None => admit(),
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
        check: LifecycleCheck,
    ) -> ServiceResult<()> {
        self.check_open()?;
        let mut nodes = self.subtree(root).await?;
        let tree = self.get_session(root).await?.root;
        let stopping = Arc::new(TreeStop::new(tree, root, &nodes));
        self.close_checked(
            root,
            CloseMode::Stop,
            ClosePolicy::Stop,
            false,
            Some(stopping),
            check.clone(),
        )
        .await?;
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
            let results: Vec<ServiceResult<()>> = stream::iter(victims)
                .map(|id| {
                    self.close_checked(
                        id,
                        CloseMode::Stop,
                        ClosePolicy::Stop,
                        true,
                        None,
                        check.clone(),
                    )
                })
                .buffer_unordered(TREE_CONCURRENCY)
                .collect()
                .await;
            for error in results.into_iter().filter_map(Result::err) {
                if error.code == fleet_protocol::ErrorCode::Unauthorized {
                    return Err(error);
                }
                failures.push(error);
            }
            // Sessions a still-running descendant created meanwhile.
            nodes = self.subtree(root).await?;
            TreeStop::new(tree, root, &nodes)
                .apply(self, &check, true, &|| Ok(()))
                .await?;
        }
        match failures.into_iter().next() {
            None => Ok(()),
            Some(first) => Err(ServiceError::new(
                first.code,
                format!("a descendant could not be stopped: {}", first.message),
            )),
        }
    }

    /// Interrupts the running turns of `root` and its descendants
    /// (`scope: Tree`). `Conflict` only if nothing in the tree was running.
    pub(super) async fn interrupt_tree(
        self: &Arc<Self>,
        root: SessionId,
        check: LifecycleCheck,
    ) -> ServiceResult<()> {
        self.check_open()?;
        check.check(root).await?;
        let selected = TreeStop::new(root, root, &self.subtree(root).await?).ids;
        check.targets(&selected).await?;
        let results: Vec<ServiceResult<bool>> = stream::iter(selected)
            .map(|id| self.interrupt_if_running(id, id != root, check.clone()))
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
    async fn interrupt_if_running(
        &self,
        id: SessionId,
        ancestor: bool,
        check: LifecycleCheck,
    ) -> ServiceResult<bool> {
        let Some(live) = self.index.live(id) else {
            return Ok(false);
        };
        match live
            .call(|reply| Command::Interrupt {
                reply,
                ancestor,
                check,
            })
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
