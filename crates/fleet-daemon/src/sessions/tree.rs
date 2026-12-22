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
    fn new(tree: SessionId, ids: Vec<SessionId>) -> Self {
        Self { tree, ids }
    }

    pub(super) fn announce(&self, env: &Env) {
        if let Some(hooks) = env.hooks() {
            hooks.tree_stopping(self.tree, &self.ids);
        }
    }
}

impl Env {
    async fn admitted_tree_ids(
        &self,
        root: SessionId,
        nodes: &[TreeNode],
        admission: Option<(&crate::reach::Reach, &crate::ctx::Caller)>,
    ) -> Vec<SessionId> {
        let mut ids = Vec::with_capacity(nodes.len() + 1);
        ids.push(root);
        for node in nodes {
            if let Some((reach, caller)) = admission
                && self
                    .check_session_admission(node.id, reach, caller)
                    .await
                    .is_err()
            {
                continue;
            }
            ids.push(node.id);
        }
        ids
    }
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
    ) -> ServiceResult<Vec<crate::attachments::DaemonCleanupTicket>> {
        self.stop_tree_with_admission(root, None).await
    }

    /// Stops `root` and every descendant (`scope: Tree`) with optional
    /// per-session lifecycle admission checks.
    pub(super) async fn stop_tree_with_admission(
        self: &Arc<Self>,
        root: SessionId,
        admission: Option<(&crate::reach::Reach, &crate::ctx::Caller)>,
    ) -> ServiceResult<Vec<crate::attachments::DaemonCleanupTicket>> {
        self.check_open()?;
        let mut nodes = self.subtree(root).await?;
        let tree = self.get_session(root).await?.root;
        let ids = self.admitted_tree_ids(root, &nodes, admission).await;
        let stopping = Arc::new(TreeStop::new(tree, ids));
        let root_outcome = self
            .close_session(
                root,
                CloseMode::Stop,
                ClosePolicy::Stop,
                false,
                Some(stopping),
                admission,
                None,
            )
            .await?;
        let mut stopped: Vec<crate::attachments::DaemonCleanupTicket> =
            root_outcome.stop_ticket.into_iter().collect();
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
            let results: Vec<ServiceResult<Option<crate::attachments::DaemonCleanupTicket>>> =
                stream::iter(victims)
                    .map(|id| {
                        let env = Arc::clone(&env);
                        async move { env.stop_as_descendant_with_admission(id, admission).await }
                    })
                    .buffer_unordered(TREE_CONCURRENCY)
                    .collect()
                    .await;
            for result in results {
                match result {
                    Ok(Some(ticket)) => stopped.push(ticket),
                    Ok(None) => {}
                    Err(error) => failures.push(error),
                }
            }
            // Sessions a still-running descendant created meanwhile.
            nodes = match self.subtree(root).await {
                Ok(nodes) => nodes,
                Err(error) => {
                    self.attachments.discard_staged_batch(stopped).await;
                    return Err(error);
                }
            };
            let ids = self.admitted_tree_ids(root, &nodes, admission).await;
            TreeStop::new(tree, ids).announce(self);
        }
        match failures.into_iter().next() {
            None => Ok(stopped),
            Some(first) => {
                self.attachments.discard_staged_batch(stopped).await;
                Err(ServiceError::new(
                    first.code,
                    format!("a descendant could not be stopped: {}", first.message),
                ))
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
    use fleet_core::SessionId;
    use fleet_core::model::{PermissionMode, SessionState};
    use fleet_protocol::RequestBody;
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::StopScope;

    async fn put_pair(
        k: &crate::Kernel,
        r_mode: PermissionMode,
        c_state: SessionState,
        c_mode: PermissionMode,
    ) -> (SessionId, SessionId) {
        let mut r = super::super::tabs::tests::row();
        (r.state, r.permission_mode) = (SessionState::Parked, r_mode);
        let mut c = super::super::tabs::tests::row();
        (c.state, c.permission_mode, c.parent, c.root, c.project_id) =
            (c_state, c_mode, Some(r.id), r.id, r.project_id);
        let ids = (r.id, c.id);
        for row in [r, c] {
            k.sessions
                .env
                .store()
                .write(fleet_store::WriteCmd::UpsertSession(row))
                .await
                .unwrap();
        }
        ids
    }

    async fn stage(k: &crate::Kernel, id: SessionId, name: &str) -> std::path::PathBuf {
        k.attachments
            .stage_for_test(id, name.into(), b"x".to_vec())
            .await
            .unwrap()
            .path
    }

    async fn wait_for(mut cond: impl FnMut() -> bool) {
        let dl = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !cond() {
            assert!(tokio::time::Instant::now() < dl);
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    #[tokio::test]
    async fn stop_scope_tree_cuts_off_and_discards_descendant_uploads() {
        use fleet_core::model::{HarnessKind, HarnessRef};
        use fleet_harness::CloseMode;
        use fleet_harness::fake::{FakeConfig, FakeDriver};
        let dir = tempfile::tempdir().unwrap();
        let drivers = crate::DriverRegistry::new()
            .with(std::sync::Arc::new(FakeDriver::new(FakeConfig::default())));
        let k = crate::Kernel::open(
            crate::Paths::new(dir.path().join("home")),
            crate::DaemonConfig::default(),
            drivers,
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let ctx = crate::ctx::RequestCtx::internal();
        let stop = |id, scope| k.handle(&ctx, RequestBody::StopSession { id, scope });
        let (plan, full) = (PermissionMode::Plan, PermissionMode::FullAccess);
        let (parked, stopped) = (SessionState::Parked, SessionState::Stopped);

        // 1. Tree stop cuts off and discards uploads for root and descendants.
        let (r0, c0) = put_pair(&k, plan, parked.clone(), plan).await;
        let (r0_up, c0_up) = (stage(&k, r0, "r.txt").await, stage(&k, c0, "c.txt").await);
        let pre = k.attachments.admit_upload(c0);
        stop(r0, StopScope::Tree).await.unwrap();
        assert!(!r0_up.exists() && !c0_up.exists());
        let late = k
            .attachments
            .stage_with_ticket_for_test(pre, "l.txt".into(), b"x".to_vec());
        assert_eq!(late.await.unwrap_err().code, ErrorCode::Conflict);
        assert!(!k.attachments.session_dir(c0).join("staged").exists());

        // 2. Cold descendant above caller reach keeps state, staged upload, and queued work intact.
        let (r1, c1) = put_pair(&k, plan, parked.clone(), full).await;
        let (r1_up, c1_up) = (stage(&k, r1, "r1.txt").await, stage(&k, c1, "c1.txt").await);
        k.broker.queue_wake_for_test(r1, c1);
        let q_tok = tokio_util::sync::CancellationToken::new();
        k.sessions.env.queued_opens.lock().insert(c1, q_tok.clone());
        let caller = crate::ctx::Caller::Unverified {
            conflicting_session_evidence: false,
        };
        let adm = Some((k.reach.as_ref(), &caller));
        let close = |id, scope| {
            k.sessions
                .close_from_request(&ctx, id, scope, CloseMode::Stop, adm)
        };
        assert_eq!(
            close(r1, StopScope::Tree).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        assert_eq!(k.sessions.get(c1).await.unwrap().state, parked);
        assert!(!r1_up.exists() && c1_up.exists());
        assert!(k.broker.has_queued_wake_for_test(r1, c1) && !q_tok.is_cancelled());
        let claim = k.sessions.env.claim(c1).unwrap();
        assert_eq!(
            close(c1, StopScope::Session).await.unwrap_err().code,
            ErrorCode::Unauthorized
        );
        assert!(!q_tok.is_cancelled());
        drop(claim);
        k.sessions.env.queued_opens.lock().remove(&c1);

        // 3. Tree stop skips already-Stopped descendant; explicit root stop cleans it.
        let (r2, c2) = put_pair(&k, plan, stopped.clone(), plan).await;
        let (r2_up, c2_up) = (stage(&k, r2, "r2.txt").await, stage(&k, c2, "c2.txt").await);
        stop(r2, StopScope::Tree).await.unwrap();
        assert!(!r2_up.exists() && c2_up.exists());
        stop(c2, StopScope::Session).await.unwrap();
        assert!(!c2_up.exists());

        // 4. Cancelled live and cold stop requesters still run detached attachment cleanup.
        let req = serde_json::json!({
            "harness": HarnessRef::new(HarnessKind::Fake), "cwd": dir.path(), "no_endpoint": true
        });
        let live_id = k
            .sessions
            .create(&ctx, serde_json::from_value(req).unwrap())
            .await
            .unwrap()
            .id;
        let (cold_id, _) = put_pair(&k, plan, parked, plan).await;
        k.deps.store.flush().await.unwrap();
        for (sid, name) in [(live_id, "live.txt"), (cold_id, "cold.txt")] {
            let up = stage(&k, sid, name).await;
            let (etx, erx) = tokio::sync::oneshot::channel();
            let (utx, urx) = std::sync::mpsc::channel();
            let (etx, urx) = (
                parking_lot::Mutex::new(Some(etx)),
                parking_lot::Mutex::new(urx),
            );
            let st = k.deps.store.clone();
            let blocker = tokio::spawn(async move {
                let empty = fleet_store::WriteCmd::Batch(Vec::new());
                st.write_if(empty, move || {
                    etx.lock().take().unwrap().send(()).unwrap();
                    urx.lock()
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .is_ok()
                })
                .await
            });
            erx.await.unwrap();
            let (k_req, ctx_req) = (std::sync::Arc::clone(&k), ctx.clone());
            let req = tokio::spawn(async move {
                let _ = k_req
                    .sessions
                    .close_from_request(&ctx_req, sid, StopScope::Session, CloseMode::Stop, None)
                    .await;
            });
            wait_for(|| k.deps.store.stats().queue_depth > 0).await;
            req.abort();
            let _ = req.await;
            utx.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            wait_for(|| !up.exists() && k.attachments.active_cleanup_count() == 0).await;
            assert!(!up.exists());
        }

        // 5. Kernel::shutdown cancels a sleeping detached cleanup retry immediately.
        let (r3, _) = put_pair(&k, plan, stopped, plan).await;
        let _r3_up = stage(&k, r3, "r3.txt").await;
        let lock = k.attachments.hold_shared_lock_for_test(r3);
        stop(r3, StopScope::Session).await.unwrap();
        assert_eq!(k.attachments.active_cleanup_count(), 1);
        let t0 = std::time::Instant::now();
        k.shutdown().await;
        wait_for(|| k.attachments.active_cleanup_count() == 0).await;
        assert!(t0.elapsed() < std::time::Duration::from_secs(2));
        drop(lock);
    }
}
