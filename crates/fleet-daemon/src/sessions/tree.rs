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
//! - the named session is asked first, so a refusal changes nothing. When its close
//!   begins, its descendants close beside it, at most [`SHUTDOWN_PARALLELISM`] at
//!   once: no close waits for a slow one. They are stopped also when the named
//!   session does not close, unless the caller may not stop it;
//! - a stop runs in a task of its own: when the time of its caller ends, or the
//!   caller leaves, only the answer ends;
//! - a descendant is told why before it goes: a stopped one gets an
//!   `ancestor_stopped` notice, an interrupted one `ancestor_interrupted`;
//! - a stop re-walks the tree for sessions created while it was running
//!   (up to [`MAX_ROUNDS`] times) so a busy grandchild cannot spawn a
//!   straggler past it.

use std::collections::HashSet;
use std::sync::Arc;

use fleet_core::{SessionId, WorktreeId};
use fleet_harness::CloseMode;
use fleet_store::sessions::{self, TreeNode};
use futures::stream::{self, StreamExt as _};
use tokio_util::sync::CancellationToken;

use super::actor::{CallError, ClosePolicy, Command};
use super::lifecycle::SHUTDOWN_PARALLELISM;
use super::ops::check_target;
use super::{SessionManager, env::Env};
use crate::ctx::Caller;
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::reach::{CallerAuthority, Reach};

/// Largest subtree a tree operation accepts.
pub(super) const MAX_TREE: usize = 8192;
/// Descendants interrupted or reopened at once.
pub(super) const TREE_CONCURRENCY: usize = 16;
/// Re-walks of the tree for sessions that appeared during a stop.
const MAX_ROUNDS: usize = 4;

/// A caller that is compared, and its own delegates, which are free. `None`: nothing to compare.
pub(super) type Compared = Option<(CallerAuthority, HashSet<SessionId>)>;

pub(super) struct TreeStop {
    pub(super) started: tokio::time::Instant,
    announced: std::sync::Once,
    /// The close of the named session goes on, after its announcement: only its end is open.
    pub(super) accepted: CancellationToken,
    tree: SessionId,
    ids: Vec<SessionId>,
    /// The named session, when it did not close: only the starts below it end.
    stays: Option<SessionId>,
}

impl TreeStop {
    fn new(tree: SessionId, root: SessionId, nodes: &[TreeNode]) -> Self {
        Self {
            started: tokio::time::Instant::now(),
            announced: std::sync::Once::new(),
            accepted: CancellationToken::new(),
            tree,
            ids: std::iter::once(root)
                .chain(nodes.iter().map(|node| node.id))
                .collect(),
            stays: None,
        }
    }

    pub(super) fn announce(&self, env: &Env) {
        if let Some(hooks) = env.hooks() {
            self.announced
                .call_once(|| hooks.tree_stopping(self.tree, &self.ids, self.stays));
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

    /// Compares the caller with each of `ids` before the first one changes. The answer serves
    /// for the whole request: the stop of a root can end the process of its caller.
    async fn check_targets(
        &self,
        admission: Option<(&Reach, &Caller)>,
        ids: &[SessionId],
    ) -> ServiceResult<Option<CallerAuthority>> {
        let Some((reach, caller)) = admission else {
            return Ok(None);
        };
        self.check_ids(reach.authority(caller).await, ids).await
    }

    async fn check_ids(
        &self,
        auth: CallerAuthority,
        ids: &[SessionId],
    ) -> ServiceResult<Option<CallerAuthority>> {
        if auth.floor == Some(fleet_core::model::PermissionMode::FullAccess) {
            return Ok(None);
        }
        for &id in ids {
            let live = self.index.live(id);
            if let Err(mut error) = check_target(self, &auth, id, live.as_deref()).await {
                // Each local caller can read each session; a rule for reads belongs here.
                let title = self.get_session(id).await?.title;
                error.message = format!("Nothing changed, see \"{title}\". {}", error.message);
                return Err(error);
            }
        }
        Ok(Some(auth))
    }

    /// Stops `root` and every descendant (`scope: Tree`), also when the caller leaves.
    pub(super) async fn stop_tree(
        self: &Arc<Self>,
        root: SessionId,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<()> {
        let env = Arc::clone(self);
        let admission = admission.map(|(reach, caller)| (reach.clone(), caller.clone()));
        let stop = async move { env.stop_whole_tree(root, admission).await };
        let stopped = tokio::spawn(stop).await;
        stopped.map_err(|_| ServiceError::internal("tree stop task failed"))?
    }

    async fn stop_whole_tree(
        self: &Arc<Self>,
        root: SessionId,
        admission: Option<(Reach, Caller)>,
    ) -> ServiceResult<()> {
        self.check_open()?;
        let admission = admission.as_ref().map(|own| (&own.0, &own.1));
        let mut nodes = self.subtree(root).await?;
        let tree = self.get_session(root).await?.root;
        let stopping = Arc::new(TreeStop::new(tree, root, &nodes));
        let auth = &self.check_targets(admission, &stopping.ids).await?;
        let mut closed = Box::pin(self.close_session(
            root,
            CloseMode::Stop,
            ClosePolicy::Stop,
            false,
            Some(Arc::clone(&stopping)),
            admission,
            None,
        ));
        // Only a root that accepts its close lets the others go. Nobody waits here for its end.
        let refused = tokio::select! {
            biased;
            ended = &mut closed => Some(ended.err()),
            () = stopping.accepted.cancelled() => None,
        };
        let mut closing = refused.is_none().then_some(closed);
        let mut attempted: HashSet<SessionId> = HashSet::new();
        let mut failures: Vec<(SessionId, ServiceError)> = Vec::new();
        if let Some(error) = refused.flatten() {
            if error.unsent_cause == Some(UnsentCause::CallerRefused) {
                return Err(error);
            }
            // The root did not stop. The sessions below it still do.
            failures.push((root, error));
            // They share the first list, which has the root as stopping. Each round has its own.
            stopping.announced.call_once(|| {});
        }
        let mut end = None;
        for round in 0..=MAX_ROUNDS {
            // In this order a start that is too early to be ended here has a row below.
            let mut found = TreeStop::new(tree, root, &nodes);
            found.stays = failures.iter().map(|(id, _)| *id).find(|id| *id == root);
            found.announce(self);
            // It can take the last message that held the run of a session that refused. No close
            // of that session comes after it.
            if let Some(hooks) = self.hooks() {
                for (id, _) in &failures {
                    hooks.may_start_again(*id);
                }
            }
            #[cfg(feature = "test-support")]
            self.close_pauses.tree_stop.pause(root).await;
            // After a failed read the last list counts, and the next round reads again.
            let unread = self.subtree(root).await.map(|read| nodes = read).err();
            let victims: Vec<SessionId> = nodes
                .iter()
                .filter(|n| attempted.insert(n.id))
                .map(|n| n.id)
                .collect();
            let root_end = closing.take();
            if root_end.is_none() && (victims.is_empty() || round == MAX_ROUNDS) {
                let late = || ServiceError::unavailable("new sessions still start in it");
                end = unread.or_else(|| (!victims.is_empty()).then(late));
                break;
            }
            let env = Arc::clone(self);
            let below = stream::iter(victims)
                .map(|id| {
                    let env = Arc::clone(&env);
                    let stopping = Arc::clone(&stopping);
                    async move {
                        let stopped = env.stop_as_descendant(id, stopping, auth.as_ref()).await;
                        stopped.err().map(|error| (id, error))
                    }
                })
                .buffer_unordered(SHUTDOWN_PARALLELISM)
                .collect::<Vec<Option<(SessionId, ServiceError)>>>();
            // The next read needs the end of the root: then it can start nothing more.
            let root_end = async { root_end?.await.err().map(|error| (root, error)) };
            let (root_end, below) = tokio::join!(root_end, below);
            failures.extend(root_end.into_iter().chain(below.into_iter().flatten()));
        }
        let ids = failures.iter().take(20).map(|(id, _)| id.to_string());
        let ids = ids.collect::<Vec<_>>().join(", ");
        let first = self.get_session(failures.first().map_or(root, |(id, _)| *id));
        let see = first.await.map(|row| format!("see \"{}\" ", row.title));
        let see = see.unwrap_or_default();
        let left = match failures.len() {
            0 => "The root is stopped".to_owned(),
            n => format!("{n} of the tree did not stop ({see}{ids})"),
        };
        let (error, rest) = match (end, failures.into_iter().next()) {
            (None, None) => return Ok(()),
            // Nothing is below the root.
            (None, Some((_, first))) if attempted.is_empty() => return Err(first),
            (None, Some((_, first))) => (first, "the others had ended when this was read"),
            (Some(end), _) => (end, "more can still run below, so stop the tree again"),
        };
        let text = format!("{left}, {rest}: {}", error.message);
        Err(ServiceError::new(error.code, text))
    }

    /// Interrupts the running turns of `root` and its descendants
    /// (`scope: Tree`). `Conflict` only if nothing in the tree was running.
    pub(super) async fn interrupt_tree(
        self: &Arc<Self>,
        root: SessionId,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<()> {
        self.check_open()?;
        let nodes = self.subtree(root).await?;
        let targets: Vec<(SessionId, bool)> = std::iter::once((root, false))
            .chain(nodes.iter().map(|n| (n.id, true)))
            .filter(|(id, _)| self.index.live(*id).is_some())
            .collect();
        let ids: Vec<_> = targets.iter().map(|(id, _)| *id).collect();
        self.check_targets(admission, &ids).await?;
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

impl SessionManager {
    /// Compares the caller with each session of `worktree`, in any state: the folder has their
    /// work. The caller's own delegates are free, as with `fleet_delegate_stop`.
    pub(crate) async fn check_worktree(
        &self,
        worktree: WorktreeId,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<Compared> {
        let (env, Some((reach, caller))) = (&self.env, admission) else {
            return Ok(None);
        };
        let read = move |conn: &_| sessions::in_worktree(conn, worktree);
        let mut ids = env.store().read(read).await?;
        // A new session has a lease before it has a row that can be compared.
        let open = |id: &&SessionId| env.index.get(**id).is_some();
        let known = ids.iter().filter(open).count() + env.jobs.count_in(worktree);
        if env.worktrees.lease_count(worktree) as usize > known {
            let text = "a session is starting in this worktree; try again";
            return Err(ServiceError::conflict(text));
        }
        let mut own = HashSet::new();
        if let Some(me) = caller.session() {
            // Without this list each session is compared.
            let below = env.subtree(*me).await.unwrap_or_default();
            own.extend(below.iter().map(|node| node.id));
        }
        // After the reads, and one time for the whole compare.
        let auth = reach.authority(caller).await;
        own.retain(|_| caller.session().is_some_and(|me| auth.tree.contains(me)));
        ids.retain(|id| !own.contains(id));
        let auth = env.check_ids(auth, &ids).await?;
        #[cfg(feature = "test-support")]
        if let Some(me) = caller.session() {
            env.close_pauses.tree_stop.pause(*me).await;
        }
        Ok(auth.map(|auth| (auth, own)))
    }
}
