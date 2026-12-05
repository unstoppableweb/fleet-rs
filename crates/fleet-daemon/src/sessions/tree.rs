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
use std::sync::atomic::Ordering;

use fleet_core::SessionId;
use fleet_harness::CloseMode;
use fleet_protocol::ErrorCode;
use fleet_store::sessions::{self, TreeNode};
use futures::stream::{self, StreamExt as _};

use super::actor::{CallError, ClosePolicy, Command};
use super::env::Env;
use crate::error::{ServiceError, ServiceResult};
use crate::reach::{LifecycleCheck, tree_refusal};

/// Largest subtree a tree operation accepts.
pub(super) const MAX_TREE: usize = 8192;
/// Descendants stopped/interrupted at once.
pub(super) const TREE_CONCURRENCY: usize = 16;
/// Re-walks of the tree for sessions that appeared during a stop.
const MAX_ROUNDS: usize = 4;

pub(super) struct TreeStop {
    tree: Option<SessionId>,
    ids: Vec<SessionId>,
}

impl TreeStop {
    fn new(tree: SessionId, root: SessionId, nodes: &[TreeNode]) -> Self {
        Self {
            tree: Some(tree),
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
        let root = self.ids[0];
        let revision = env.store().session_revision();
        let modes = env.index.mode_revision.load(Ordering::SeqCst);
        let auth = check.targets(&self.ids, true).await?;
        if auth.is_some()
            && (revision.is_none()
                || !env
                    .subtree(root)
                    .await?
                    .iter()
                    .map(|node| node.id)
                    .eq(self.ids[1..].iter().copied()))
        {
            return Err(tree_refusal());
        }
        #[cfg(any(test, feature = "test-support"))]
        if announce || self.tree.is_none() {
            env.lifecycle_admission_pause.pause(root).await;
        }
        let validate = || {
            admit()?;
            if let Some((_, epoch)) = &auth
                && (env.store().session_revision() != revision
                    || env.index.mode_revision.load(Ordering::SeqCst) != modes
                    || !epoch.is_current())
            {
                return Err(tree_refusal());
            }
            Ok(())
        };
        if let (Some(hooks), Some(tree)) = (env.hooks(), self.tree) {
            hooks.tree_stopping(
                tree,
                &self.ids,
                auth.as_ref().map(|(auth, _)| auth),
                announce,
                &validate,
            )?;
        }
        validate()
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
        mut check: LifecycleCheck,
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
        check.track_tree_refusal();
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
            let close = |id| {
                self.close_checked(
                    id,
                    CloseMode::Stop,
                    ClosePolicy::Stop,
                    true,
                    None,
                    check.clone(),
                )
            };
            self.finish_tree(root, &check, victims.into_iter(), close, |result| {
                if let Err(error) = result {
                    failures.push(error);
                }
            })
            .await?;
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
        mut check: LifecycleCheck,
    ) -> ServiceResult<()> {
        self.check_open()?;
        check.check(root).await?;
        let mut selected = TreeStop::new(root, root, &self.subtree(root).await?);
        selected.tree = None;
        selected.apply(self, &check, false, &|| Ok(())).await?;
        check.track_tree_refusal();
        let interrupt = |id| self.interrupt_if_running(id, id != root, check.clone());
        let mut interrupted = 0usize;
        let mut first_error = None;
        self.finish_tree(
            root,
            &check,
            selected.ids.into_iter(),
            interrupt,
            |result| match result {
                Ok(true) => interrupted += 1,
                Ok(false) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            },
        )
        .await?;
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

    async fn finish_tree<T, Task: Future<Output = ServiceResult<T>>>(
        &self,
        root: SessionId,
        check: &LifecycleCheck,
        ids: impl Iterator<Item = SessionId>,
        task: impl FnMut(SessionId) -> Task,
        mut record: impl FnMut(ServiceResult<T>),
    ) -> ServiceResult<()> {
        #[cfg(not(feature = "test-support"))]
        let _ = (self, root);
        let tasks = ids.take_while(|_| !check.tree_refused()).map(task);
        let mut pending = stream::iter(tasks).buffer_unordered(TREE_CONCURRENCY);
        let mut refusal = None;
        while let Some(result) = pending.next().await {
            match result {
                Err(error) if error.code == ErrorCode::Unauthorized => {
                    if refusal.is_none() {
                        check.refuse_tree();
                        refusal = Some(error);
                        #[cfg(feature = "test-support")]
                        self.lifecycle_admission_pause.pause(root).await;
                    }
                }
                result => record(result),
            }
        }
        refusal.map_or(Ok(()), Err)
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
            Err(CallError::Rejected(e) | CallError::Busy(e)) if e.code == ErrorCode::Conflict => {
                Ok(false)
            }
            Err(CallError::Rejected(e) | CallError::Busy(e)) => Err(e),
        }
    }
}
