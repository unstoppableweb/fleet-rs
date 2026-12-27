use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use bytes::{BufMut, Bytes};
use fleet_core::plugins::{ExtensionConsent, ExtensionOperation, PluginSelection};
use fleet_plugins::PluginRef;
use fleet_protocol::ErrorCode;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::credentials::ToolRetry;
use crate::ctx::RequestCtx;
use crate::ext_worker::{Attempt, End, ExtWorkers, Worker, WorkerError};
use crate::{Kernel, ServiceError, ServiceResult};

mod queue;
pub(crate) use queue::Queue;

const PROBE_ROOT: &str = "67fd3f8b225031ddc3b66a70776ded14b7aaf9a0359958fbf46a7cb107e19526";

struct Admission {
    session: u64,
    scope: Arc<Scope>,
    component: Bytes,
    tool: String,
    arguments: String,
    charge: queue::Charge,
    deadline: Option<Instant>,
}

pub(crate) struct Scope {
    activation: u64,
    approval: ExtensionConsent,
    gate: Mutex<()>,
    released: Notify,
    retired: CancellationToken,
}

impl Scope {
    fn retire(&self) {
        self.cancel(&self.retired);
    }

    fn cancel(&self, token: &CancellationToken) {
        let gate = self.gate.lock();
        token.cancel();
        drop(gate);
        self.released.notify_waiters();
    }

    fn matches(&self, next: &ExtensionConsent) -> bool {
        !next.stale
            && next.stamp.pending_from.is_none()
            && next.is_supported()
            && self.approval.digest == next.digest
            && self.approval.grants == next.grants
            && self.approval.mode.as_str() == next.mode.as_str()
    }
}

#[derive(Default)]
pub(crate) struct Scopes(Mutex<Vec<Arc<Scope>>>);

impl Scopes {
    pub(crate) fn bind(
        &self,
        approval: &ExtensionConsent,
        activation: Option<u64>,
    ) -> Option<Arc<Scope>> {
        let mut scopes = self.0.lock();
        if let Some(scope) = scopes.iter().find(|scope| scope.approval.id == approval.id) {
            return scope.matches(approval).then(|| Arc::clone(scope));
        }
        let scope = Arc::new(Scope {
            activation: activation?,
            approval: approval.clone(),
            gate: Mutex::new(()),
            released: Notify::new(),
            retired: CancellationToken::new(),
        });
        scopes.push(Arc::clone(&scope));
        Some(scope)
    }

    /// An unchanged approval keeps its scope. Retirement precedes the write,
    /// so even a failed withdrawal can end a scope without changing consent.
    pub(crate) fn retain(&self, selection: &PluginSelection) {
        self.0.lock().retain(|scope| {
            let id = &scope.approval.id;
            let keep = selection.is_enabled(id)
                && selection
                    .consent(id)
                    .is_some_and(|next| scope.matches(next));
            if !keep {
                scope.retire();
            }
            keep
        });
    }

    pub(crate) fn close(&self) {
        for scope in self.0.lock().drain(..) {
            scope.retire();
        }
    }
}

impl Drop for Scopes {
    fn drop(&mut self) {
        self.close();
    }
}

fn refused() -> ServiceError {
    ServiceError::new(ErrorCode::Unauthorized, "extension tool call refused")
}

impl Kernel {
    async fn extension_authority(&self, ctx: &RequestCtx) -> ServiceResult<u64> {
        let seen = self.deps.credentials.authority_generation();
        match Self::full_access_authority(&self.reach, &ctx.caller).await {
            Ok(epoch) => Ok(epoch),
            Err(_) if self.reach.authority_settled(seen) => Err(refused()),
            Err(_) => Err(queue::busy()),
        }
    }

    async fn approved_extension(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        mut epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<(PluginRef, Arc<Scope>)> {
        let mut refreshes = 0;
        loop {
            let result = self
                .extension_at_epoch(ctx, extension, epoch, activation)
                .await;
            #[cfg(test)]
            if result.is_err()
                && let Some(&id) = ctx.caller.session()
            {
                tests::AFTER_REFUSAL.pause(id).await;
            }
            if let Some(approved) = result? {
                return Ok(approved);
            }
            if self.reach.authority_settled(epoch) {
                return Err(refused());
            }
            if refreshes >= crate::credentials::AUTHORITY_RECHECKS {
                return Err(queue::busy());
            }
            epoch = self.extension_authority(ctx).await?;
            refreshes += 1;
        }
    }

    async fn extension_at_epoch(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<Option<(PluginRef, Arc<Scope>)>> {
        let id = *ctx.caller.session().ok_or_else(refused)?;
        let plugins = &self.deps.plugins;
        let _guard = plugins.selection_lock().lock_owned().await;
        let record = plugins.session_selection(id).await?.ok_or_else(refused)?;
        let entry = plugins.get(extension).await?;
        let approval = record
            .selection
            .active_extension(&entry)
            .filter(|approval| {
                approval.id == extension && approval.allows(ExtensionOperation::Tool)
            })
            .ok_or_else(refused)?;
        let mut retry = ToolRetry::default();
        let caller = std::future::poll_fn(|cx| {
            retry.poll(cx, refused, |retry, _| {
                let Some(recheck) = ctx.list_peer.and_then(|peer| peer.sample(&ctx.caller)) else {
                    return Ok(None);
                };
                self.sessions
                    .with_full_access_caller(
                        retry,
                        &ctx.caller,
                        ctx.tool_credential_generation,
                        epoch,
                        false,
                        |_, _, grant| (recheck(), grant),
                    )
                    .map(Some)
            })
        })
        .await
        .map_err(|error| match error.code {
            ErrorCode::Unavailable => queue::busy(),
            _ => error,
        })?;
        let Some((verified, granted)) = caller else {
            return Ok(None);
        };
        if !verified {
            return Err(refused());
        }
        #[cfg(test)]
        let granted = granted && !tests::GRANT_REMOVED.is_on(id);
        if !granted {
            return Err(ServiceError::new(
                ErrorCode::Unauthorized,
                "extension tools require a Fleet tool grant for this session",
            ));
        }
        let plugin = crate::plugins::plugin_ref(&entry)?;
        let generation = ctx.tool_credential_generation.ok_or_else(refused)?;
        let scope = self
            .sessions
            .extension_scope(id, generation, approval, activation)
            .ok_or_else(refused)?;
        Ok(Some((plugin, scope)))
    }

    async fn admit_extension(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        tool: &str,
        arguments: &Value,
    ) -> ServiceResult<Admission> {
        self.admit_package(ctx, extension, tool, arguments, |approval| {
            approval.id == "probe" && approval.digest == PROBE_ROOT
        })
        .await
    }

    async fn admit_package(
        &self,
        ctx: &RequestCtx,
        extension: &str,
        tool: &str,
        arguments: &Value,
        pinned: fn(&ExtensionConsent) -> bool,
    ) -> ServiceResult<Admission> {
        static NEXT_ACTIVATION: AtomicU64 = AtomicU64::new(1);
        let deadline = ctx.meta.deadline_ms.and_then(|ms| {
            tokio::time::Instant::now().checked_add(std::time::Duration::from_millis(ms))
        });
        let session = ctx.tool_credential_generation.ok_or_else(refused)?;
        if !arguments.is_object() {
            return Err(refused());
        }
        let epoch = self.deps.credentials.authority_generation();
        let activation = NEXT_ACTIVATION
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| refused())?;
        let approved = self
            .approved_extension(ctx, extension, epoch, Some(activation))
            .await?;
        if self.is_shutting_down() {
            return Err(ServiceError::unavailable("daemon is stopping").not_sent());
        }
        if !pinned(&approved.1.approval) {
            return Err(refused());
        }
        let owner = *ctx.caller.session().ok_or_else(refused)?;
        let mut charge = self.queue().reserve(extension, owner)?;
        let mut encoded = Vec::new();
        let output = (&mut encoded).limit(fleet_protocol::extension::MAX_FRAME);
        serde_json::to_writer(output.writer(), arguments).map_err(|_| queue::busy())?;
        encoded.shrink_to_fit();
        let size = encoded.len();
        let arguments = String::from_utf8(encoded).map_err(|_| refused())?;
        let store = self.deps.plugins.store().clone();
        let name = extension.to_owned();
        let requested = tool.to_owned();
        let (component, tool, approved, charge) = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            tokio::runtime::Handle::current().block_on(tests::DURING_READ.pause(owner));
            let (plugin, scope) = &approved;
            let component =
                store.extension_tool(plugin, &name, &scope.approval.grants, &requested)?;
            charge.shrink(component.len() + size);
            Some((component, requested, approved, charge))
        })
        .await
        .map_err(|_| ServiceError::unavailable("extension read failed"))?
        .ok_or_else(refused)?;
        #[cfg(test)]
        tests::BEFORE_RECHECK.pause(owner).await;
        let (plugin, scope) = self.approved_extension(ctx, extension, epoch, None).await?;
        if plugin != approved.0 || !Arc::ptr_eq(&scope, &approved.1) {
            return Err(refused());
        }
        Ok(Admission {
            session,
            scope,
            component,
            tool,
            arguments,
            charge,
            deadline,
        })
    }
}

pub(crate) struct CallerCheck<'a> {
    kernel: &'a Kernel,
    ctx: &'a RequestCtx,
    scope: &'a Scope,
}

impl CallerCheck<'_> {
    pub(crate) async fn withdrawn(&self) {
        tokio::select! {
            () = self.ctx.cancel.cancelled() => {}
            () = self.scope.retired.cancelled() => {}
        }
    }

    pub(crate) async fn check_until(&self, deadline: Instant) -> Result<(), WorkerError> {
        let checked = timeout_at(deadline, self.run(|_| Poll::Ready(())))
            .await
            .map_err(|_| WorkerError::Busy)?;
        if Instant::now() >= deadline {
            return Err(WorkerError::Busy);
        }
        checked
    }

    pub(crate) async fn run<T>(
        &self,
        mut action: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> Result<T, WorkerError> {
        let ctx = self.ctx;
        #[cfg(test)]
        if let Some(&id) = ctx.caller.session() {
            tests::CALLER_READ.pause(id).await;
        }
        let denied = WorkerError::Denied {
            may_have_run: false,
        };
        let epoch = match self.kernel.extension_authority(ctx).await {
            Ok(epoch) => epoch,
            Err(error) if error.code == ErrorCode::ResourceExhausted => {
                return Err(WorkerError::Busy);
            }
            Err(_) => return Err(denied),
        };
        let mut retry = ToolRetry::default();
        let mut released = std::pin::pin!(self.scope.released.notified());
        std::future::poll_fn(|cx| {
            let checked = retry.poll(cx, refused, |retry, cx| {
                let Some(recheck) = ctx.list_peer.and_then(|peer| peer.sample(&ctx.caller)) else {
                    return Ok(None);
                };
                self.kernel.sessions.with_full_access_caller(
                    retry,
                    &ctx.caller,
                    ctx.tool_credential_generation,
                    epoch,
                    false,
                    |_, _, grant| {
                        let Some(gate) = self.scope.gate.try_lock() else {
                            if released.as_mut().poll(cx).is_ready() {
                                released.set(self.scope.released.notified());
                                cx.waker().wake_by_ref();
                            }
                            return Some(Poll::Pending);
                        };
                        let result = (grant
                            && !ctx.cancel.is_cancelled()
                            && !self.scope.retired.is_cancelled()
                            && recheck())
                        .then(|| action(cx));
                        drop(gate);
                        self.scope.released.notify_waiters();
                        result
                    },
                )
            });
            match ready!(checked) {
                Ok(Some(poll)) => poll.map(Ok),
                Err(error)
                    if error.code == ErrorCode::Unavailable
                        || !self.kernel.reach.authority_settled(epoch) =>
                {
                    Poll::Ready(Err(WorkerError::Busy))
                }
                _ => Poll::Ready(Err(denied.clone())),
            }
        })
        .await
    }
}

/// Let a sent call finish only while the guest cannot affect files, the network,
/// processes, secrets or other sessions. Revisit before adding such a host call.
#[derive(Clone, Debug, Default)]
pub(crate) struct Dispatch(
    Arc<AsyncMutex<Option<Running>>>,
    Arc<Mutex<Vec<compact_str::CompactString>>>,
    Arc<Notify>,
);

struct Job {
    workers: ExtWorkers,
    kernel: Arc<Kernel>,
    ctx: RequestCtx,
    call: Admission,
    attempt: Arc<Attempt>,
    deadline: Instant,
}

struct CallerGone {
    scope: Arc<Scope>,
    cancel: CancellationToken,
    finished: bool,
}

impl Drop for CallerGone {
    fn drop(&mut self) {
        if !self.finished {
            self.scope.cancel(&self.cancel);
        }
    }
}

#[derive(Debug)]
struct Running {
    last: Instant,
    attempt: Arc<Attempt>,
    worker: Worker,
    stores: Vec<Store>,
}

#[derive(Debug)]
struct Store {
    #[cfg(test)]
    watcher: Option<tokio::sync::oneshot::Receiver<()>>,
    key: Value,
    retired: CancellationToken,
    _end: tokio_util::sync::DropGuard,
}

impl Running {
    async fn close(&mut self, index: usize) -> Result<(), WorkerError> {
        let key = &self.stores[index].key;
        let reply = self
            .worker
            .exchange(&json!({"op": "close", "scope": key}))
            .await?;
        if reply["ok"] != true {
            self.worker.stop_after_refusal();
            return Err(WorkerError::Refused(reply));
        }
        self.stores.remove(index);
        Ok(())
    }

    async fn close_retired(&mut self) -> Result<(), WorkerError> {
        while let Some(index) = self
            .stores
            .iter()
            .position(|store| store.retired.is_cancelled())
        {
            self.close(index).await?;
        }
        Ok(())
    }
}

impl Dispatch {
    fn remove_ended(slot: &mut Option<Running>) {
        if let Some(running) = slot
            && let Some(cause) = running.worker.end_cause()
        {
            let _ = running.attempt.failure.set(WorkerError::Ended {
                cause,
                may_have_run: false,
            });
            *slot = None;
        }
    }

    fn watch_end(&self, worker: &Worker) {
        let slot = Arc::downgrade(&self.0);
        let notice = worker.end_notice();
        tokio::spawn(async move {
            notice.await;
            if let Some(slot) = slot.upgrade() {
                Self::remove_ended(&mut *slot.lock().await);
            }
        });
    }

    fn watch(&self, key: Value, scope: &Scope) -> Store {
        let slot = Arc::downgrade(&self.0);
        let retired = scope.retired.child_token();
        let wait = retired.clone();
        #[cfg(test)]
        let (done, watcher) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            wait.cancelled().await;
            if let Some(slot) = slot.upgrade()
                && let Some(running) = slot.lock().await.as_mut()
            {
                let _ = running.close_retired().await;
            }
            #[cfg(test)]
            let _ = done.send(());
        });
        Store {
            #[cfg(test)]
            watcher: Some(watcher),
            key,
            _end: retired.clone().drop_guard(),
            retired,
        }
    }
}

impl ExtWorkers {
    async fn invoke(
        &self,
        kernel: &Arc<Kernel>,
        ctx: &RequestCtx,
        mut call: Admission,
    ) -> Result<Value, WorkerError> {
        let approval = &call.scope.approval;
        let attempt = self.attempt(&approval.id, &approval.digest);
        let (dispatch, slot, deadline) = kernel.queue().wait(kernel, ctx, &call, self).await?;
        call.charge.leave();
        let mut caller = CallerGone {
            scope: Arc::clone(&call.scope),
            cancel: ctx.cancel.child_token(),
            finished: false,
        };
        let job = Job {
            workers: self.clone(),
            kernel: Arc::clone(kernel),
            ctx: RequestCtx {
                cancel: caller.cancel.clone(),
                ..ctx.clone()
            },
            call,
            attempt,
            deadline,
        };
        let reply = tokio::spawn(dispatch.run(slot, job)).await;
        caller.finished = true;
        let reply = reply.map_err(|_| WorkerError::Ended {
            cause: End::Unsupervised,
            may_have_run: true,
        })??;
        CallerCheck {
            kernel,
            ctx,
            scope: &caller.scope,
        }
        .check_until(Instant::now() + fleet_protocol::extension::EXCHANGE_LIMIT)
        .await
        .map_err(|error| match error {
            WorkerError::Busy => WorkerError::ReplyBusy,
            _ => WorkerError::Denied { may_have_run: true },
        })?;
        Ok(reply)
    }
}

impl Dispatch {
    async fn run(
        self,
        mut slot: OwnedMutexGuard<Option<Running>>,
        job: Job,
    ) -> Result<Value, WorkerError> {
        let call = job.call;
        let denied = WorkerError::Denied {
            may_have_run: false,
        };
        let key = json!({"session": call.session, "activation": call.scope.activation});
        let request = json!({"op": "invoke", "scope": key,
            "operation": {"op": "call-tool", "name": call.tool, "arguments_json": call.arguments}});
        let frame = json!({"id": u64::MAX, "request": request});
        if frame.to_string().len() >= fleet_protocol::extension::MAX_FRAME {
            return Err(denied);
        }
        let caller = CallerCheck {
            kernel: &job.kernel,
            ctx: &job.ctx,
            scope: &call.scope,
        };
        if job.ctx.tool_credential_generation != Some(call.session) {
            return Err(denied);
        }
        caller.check_until(job.deadline).await?;
        Self::remove_ended(&mut slot);
        let attempt = job.attempt;
        if let Some(reason) = attempt.failure.get() {
            return Err(reason.clone());
        }
        let approval = &call.scope.approval;
        if let Some(old) = slot
            .take_if(|old| old.attempt.id != approval.id || old.attempt.digest != approval.digest)
        {
            drop(old.stores);
            timeout_at(job.deadline, old.worker.stop())
                .await
                .map_err(|_| WorkerError::Busy)?;
            self.1.lock().truncate(1);
            self.2.notify_waiters();
            caller.check_until(job.deadline).await?;
        }
        let running = if let Some(running) = slot.as_mut() {
            running
        } else {
            let worker = job
                .workers
                .start_for(
                    Some(&attempt),
                    &call.component,
                    Some((&caller, job.deadline)),
                )
                .await
                .inspect_err(|reason| {
                    if !matches!(reason, WorkerError::Busy | WorkerError::Denied { .. }) {
                        let _ = attempt.failure.set(reason.clone());
                    }
                })?;
            self.watch_end(&worker);
            slot.insert(Running {
                last: Instant::now(),
                attempt,
                worker,
                stores: Vec::new(),
            })
        };
        let result = self.exchange(running, caller, key, &request).await;
        running.last = Instant::now();
        Self::remove_ended(&mut slot);
        result
    }

    async fn exchange(
        &self,
        running: &mut Running,
        caller: CallerCheck<'_>,
        key: Value,
        request: &Value,
    ) -> Result<Value, WorkerError> {
        running.close_retired().await?;
        if let Some(index) = running.stores.iter().position(|store| store.key == key) {
            running.stores[index..].rotate_left(1);
        } else {
            if running.stores.len() >= fleet_protocol::extension::MAX_STORES {
                running.close(0).await?;
            }
            let open = json!({"op": "open", "scope": key});
            let reply = running.worker.guarded(&open, Some(&caller)).await?;
            if reply["ok"] != true {
                return Err(WorkerError::Refused(reply));
            }
            running.stores.push(self.watch(key.clone(), caller.scope));
        }
        #[cfg(test)]
        if let Some(&id) = caller.ctx.caller.session() {
            tests::BEFORE_WRITE.pause(id).await;
            running.worker.pause = Some(id);
        }
        let reply = running.worker.guarded(request, Some(&caller)).await?;
        if reply["error"] == "trap" {
            running.stores.retain(|store| store.key != key);
        }
        #[cfg(test)]
        if let Some(&id) = caller.ctx.caller.session() {
            tests::AFTER_REPLY.pause(id).await;
        }
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "ext_scope_tests.rs"]
pub(crate) mod tests;
