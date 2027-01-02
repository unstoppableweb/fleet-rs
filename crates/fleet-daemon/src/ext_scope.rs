use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use bytes::{BufMut, Bytes};
use fleet_core::SessionId;
use fleet_core::model::{HarnessKind, PermissionMode};
use fleet_core::plugins::{ExtensionConsent, ExtensionOperation, PluginSelection};
use fleet_plugins::PluginRef;
use fleet_protocol::ErrorCode;
use fleet_protocol::extension::{CHECK_LIMIT, IDLE_LIMIT, WATCH_INTERVAL};
use fleet_protocol::response::ExtensionOutcome;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::credentials::{ToolBusy, ToolRetry};
use crate::ctx::{Caller, Evidence, ProcessIdentity, RequestCtx};
use crate::ext_worker::{Attempt, End, ExtWorkers, Worker, WorkerError};
use crate::{Kernel, ServiceError, ServiceResult};

mod panel;
mod queue;
mod run;
mod state;
pub(crate) use queue::Queue;
pub(crate) use run::Audit;

const REFUSED: ExtensionOutcome = ExtensionOutcome::Refused {
    outside_input: false,
};

const PROBE_ROOT: &str = "67fd3f8b225031ddc3b66a70776ded14b7aaf9a0359958fbf46a7cb107e19526";
const CHECKLIST_ROOT: &str = "39ce584fe740b7e1754fe5a9709cceac4b12866696a9233a9c09c88df432904a";
const PINS: [(&str, &str); 2] = [("probe", PROBE_ROOT), (state::CHECKLIST, CHECKLIST_ROOT)];

#[derive(Clone, Copy)]
struct Target {
    id: SessionId,
    deadline: Instant,
    binding: Option<Binding>,
    explain: bool,
}

/// The caller kind and the live session that a tool call is bound to.
#[derive(Clone, Copy)]
struct Binding {
    root: SessionId,
    process: ProcessIdentity,
    generation: u64,
    origin: Origin,
    selection: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    Person,
    Cli,
    Native,
}

impl Target {
    fn check<T>(
        self,
        kernel: &Kernel,
        ctx: &RequestCtx,
        retry: &mut ToolRetry,
        epoch: Option<u64>,
        marked: bool,
        action: impl FnOnce(bool) -> Option<T>,
    ) -> Result<Option<ServiceResult<T>>, ToolBusy> {
        let Some(bound) = self.binding else {
            return Ok(Some(Err(refused())));
        };
        let peer = match &ctx.caller {
            Caller::Person
                if bound.origin == Origin::Person && ctx.tool_credential_generation.is_none() =>
            {
                None
            }
            Caller::Internal
                if bound.origin == Origin::Native
                    && ctx.native_extension.as_deref() == Some(&(self.id, bound.generation)) =>
            {
                None
            }
            Caller::Session(agent)
                if bound.origin == Origin::Cli
                    && agent.session == Some(self.id)
                    && agent.harness == Some(bound.process)
                    && agent.evidence == Evidence::Both
                    && ctx.tool_credential_generation == Some(bound.generation) =>
            {
                let Some(check) = ctx.list_peer.and_then(|peer| peer.sample(&ctx.caller)) else {
                    return Ok(Some(Err(refused())));
                };
                Some(check)
            }
            _ => return Ok(Some(Err(refused()))),
        };
        let binding = (&self.id, &bound.process, bound.generation);
        let proof = kernel.sessions.with_full_access_target(
            retry,
            binding,
            false,
            bound.selection.is_some(),
            |selection, _, granted, row| {
                if row.root != bound.root
                    || row.harness.kind != HarnessKind::Claude
                    || peer.is_some_and(|check| !check())
                    || ctx.cancel.is_cancelled()
                {
                    return Err(refused());
                }
                if granted && bound.selection.is_some_and(|seen| seen != selection) {
                    return Err(queue::busy());
                }
                if kernel.is_shutting_down() || Instant::now() >= self.deadline {
                    return Err(queue::busy());
                }
                if granted && epoch.is_none_or(|seen| !kernel.reach.authority_settled(seen)) {
                    return Ok(None);
                }
                if marked != self.explain {
                    if let Some(reason) = &ctx.outside_input_refusal {
                        reason.store(granted && marked, Ordering::Relaxed);
                    }
                    return Err(refused());
                }
                action(granted).map(Some).ok_or_else(refused)
            },
        );
        if marked && !self.explain {
            return Ok(Some(Err(refused())));
        }
        Ok(proof?.unwrap_or_else(|| Err(refused())).transpose())
    }
}

enum Package {
    Absent,
    Tools(Vec<fleet_plugins::ExtensionTool>, Arc<Scope>),
    Call(Box<Admission>),
}

struct Admission {
    target: Target,
    scope: Arc<Scope>,
    component: Bytes,
    operation: Value,
    version: Option<String>,
    charge: queue::Charge,
}

pub(crate) struct Scope {
    activation: u64,
    approval: ExtensionConsent,
    release: ReleaseGate,
}

impl std::ops::Deref for Scope {
    type Target = ReleaseGate;

    fn deref(&self) -> &ReleaseGate {
        &self.release
    }
}

#[derive(Default)]
pub(crate) struct ReleaseGate {
    panel: Option<[Arc<std::sync::atomic::AtomicBool>; 2]>,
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
            release: ReleaseGate::default(),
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

fn root_budget<T>(target: Target) -> impl FnMut(Poll<T>, &mut Context<'_>) -> Poll<Option<T>> {
    let mut limit = None;
    move |result, cx| {
        if result.is_pending() || limit.is_some() {
            let timer = limit.get_or_insert_with(|| {
                let end = Instant::now() + std::time::Duration::from_secs(3);
                #[cfg(test)]
                tests::ROOT_WAIT.signal(target.id);
                Box::pin(tokio::time::sleep_until(target.deadline.min(end)))
            });
            if Instant::now() >= timer.deadline() || timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
        }
        result.map(Some)
    }
}

impl Kernel {
    async fn extension_target_at(
        &self,
        ctx: &RequestCtx,
        requested: Option<SessionId>,
        received: Instant,
        discovery: bool,
    ) -> Result<Target, ExtensionOutcome> {
        #[cfg(test)]
        if let Some(id) = ctx.caller.session() {
            assert!(!tests::socket::PANIC.take(*id), "test request panic");
        }
        let (id, origin) = match (&ctx.caller, requested) {
            (Caller::Internal, None) => (
                ctx.native_extension.as_ref().ok_or(REFUSED)?.0,
                Origin::Native,
            ),
            (Caller::Person, _) if !ctx.is_direct_person() || !ctx.direct_proof => {
                return Err(REFUSED);
            }
            (Caller::Session(_), _) if ctx.client.kind != fleet_protocol::ClientKind::Cli => {
                return Err(REFUSED);
            }
            (Caller::Person, Some(id)) => (id, Origin::Person),
            (Caller::Person, None) => return Err(ExtensionOutcome::MissingSession),
            (Caller::Session(_), Some(_)) => return Err(ExtensionOutcome::SessionOverride),
            (Caller::Session(agent), None) => (agent.session.ok_or(REFUSED)?, Origin::Cli),
            _ => return Err(REFUSED),
        };
        let limit = if discovery { 5_000 } else { 60_000 };
        let ms = ctx.meta.deadline_ms.unwrap_or(limit).min(limit);
        let deadline = received + std::time::Duration::from_millis(ms);
        let mut retry = ToolRetry::default();
        let lookup = std::future::poll_fn(|cx| {
            retry.poll(cx, refused, |_, _| self.sessions.extension_binding(id))
        });
        let (process, generation, root, selection) = timeout_at(deadline, lookup)
            .await
            .map_err(|_| ExtensionOutcome::Busy)?
            .map_err(|error| match error.code {
                ErrorCode::Unavailable => ExtensionOutcome::Busy,
                _ => REFUSED,
            })?;
        if Instant::now() >= deadline {
            return Err(ExtensionOutcome::Busy);
        }
        Ok(Target {
            id,
            deadline,
            explain: false,
            binding: Some(Binding {
                root,
                process,
                generation,
                origin,
                selection: discovery.then_some(selection),
            }),
        })
    }

    async fn extension_authority(&self, ctx: &RequestCtx, target: Target) -> ServiceResult<u64> {
        let binding = target.binding.ok_or_else(refused)?;
        for _ in 0..=crate::credentials::AUTHORITY_RECHECKS {
            let epoch = self.deps.credentials.authority_generation();
            let authority = match binding.origin {
                Origin::Cli => self.reach.authority(&ctx.caller).await,
                Origin::Person | Origin::Native => self.reach.session_authority(target.id).await,
            };
            if authority.tree != [target.id]
                || authority.process != Some(binding.process)
                || authority.floor != Some(PermissionMode::FullAccess)
            {
                return Err(refused());
            }
            if self.reach.authority_settled(epoch) {
                return Ok(epoch);
            }
        }
        Err(queue::busy())
    }

    async fn approved_extension(
        &self,
        ctx: &RequestCtx,
        target: Target,
        extension: &str,
        mut epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<(PluginRef, Arc<Scope>)> {
        let mut refreshes = 0;
        loop {
            let result = self
                .extension_at_epoch(ctx, target, extension, epoch, activation)
                .await;
            #[cfg(test)]
            if result.is_err() {
                tests::AFTER_REFUSAL.pause(target.id).await;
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
            epoch = self.extension_authority(ctx, target).await?;
            refreshes += 1;
        }
    }

    async fn extension_at_epoch(
        &self,
        ctx: &RequestCtx,
        target: Target,
        extension: &str,
        epoch: u64,
        activation: Option<u64>,
    ) -> ServiceResult<Option<(PluginRef, Arc<Scope>)>> {
        let id = target.id;
        let plugins = &self.deps.plugins;
        let _guard = plugins.selection_lock().lock_owned().await;
        let record = plugins.session_selection(id).await?;
        let entry = plugins.get(extension).await;
        let approval = record
            .as_ref()
            .and_then(|record| record.selection.active_extension(entry.as_ref().ok()?))
            .filter(|approval| {
                approval.id == extension && approval.allows(ExtensionOperation::Tool)
            });
        let binding = target.binding.ok_or_else(refused)?;
        let mut origin = Self::root_check(self.remote_control(), binding.root);
        let mut budget = root_budget(target);
        let mut retry = ToolRetry::default();
        let caller = std::future::poll_fn(|cx| {
            let (_lock, marked) = ready!(budget(origin(cx), cx)).ok_or_else(queue::busy)?;
            let marked = marked.ok().flatten().ok_or_else(refused)?;
            retry.poll(cx, refused, |retry, _| {
                let proof = target.check(self, ctx, retry, Some(epoch), marked, Some)?;
                Ok(Some(proof))
            })
        })
        .await
        .map_err(|error| match error.code {
            ErrorCode::Unavailable => queue::busy(),
            _ => error,
        })?;
        let Some(granted) = caller.transpose()? else {
            return Ok(None);
        };
        #[cfg(test)]
        let granted = granted && !tests::GRANT_REMOVED.is_on(id);
        if !granted {
            return Err(ServiceError::new(
                ErrorCode::Unauthorized,
                "extension tools require a Fleet tool grant for this session",
            ));
        }
        let entry = entry?;
        let approval = approval.ok_or_else(|| ServiceError::not_found("approved extension"))?;
        let plugin = crate::plugins::plugin_ref(&entry)?;
        let scope = self
            .sessions
            .extension_scope(id, binding.generation, approval, activation)
            .ok_or_else(refused)?;
        Ok(Some((plugin, scope)))
    }

    pub(crate) fn pinned(approval: &ExtensionConsent) -> bool {
        PINS.contains(&(approval.id.as_str(), approval.digest.as_str()))
    }

    async fn admit_package(
        &self,
        ctx: &RequestCtx,
        target: Target,
        extension: &str,
        tool: Option<String>,
        arguments: &Value,
        pinned: fn(&ExtensionConsent) -> bool,
    ) -> ServiceResult<Package> {
        let read = self.read_package(ctx, target, extension, tool, arguments, pinned);
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(refused()),
            () = self.deps.shutdown.cancelled() => Err(queue::busy()),
            () = tokio::time::sleep_until(target.deadline) => Err(queue::busy()),
            result = read => result.map_err(|error| match error.code {
                ErrorCode::NotFound => refused(),
                _ => error,
            }),
        }
    }

    async fn read_package(
        &self,
        ctx: &RequestCtx,
        target: Target,
        extension: &str,
        tool: Option<String>,
        arguments: &Value,
        pinned: fn(&ExtensionConsent) -> bool,
    ) -> ServiceResult<Package> {
        static NEXT_ACTIVATION: AtomicU64 = AtomicU64::new(1);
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
            .approved_extension(ctx, target, extension, epoch, Some(activation))
            .await;
        #[cfg(test)]
        tests::BEFORE_DISCOVERY.pause(target.id).await;
        let approved = match approved {
            Ok(approved) if pinned(&approved.1.approval) => approved,
            Err(error) if error.code != ErrorCode::NotFound => return Err(error),
            _ if Instant::now() >= target.deadline => return Err(queue::busy()),
            _ if tool.is_none() => return Ok(Package::Absent),
            _ => return Err(refused()),
        };
        if self.is_shutting_down() {
            return Err(ServiceError::unavailable("daemon is stopping").not_sent());
        }
        let owner = target.id;
        let mut charge = self.queue().reserve(extension, owner)?;
        let mut encoded = Vec::new();
        let output = (&mut encoded).limit(fleet_protocol::extension::MAX_FRAME);
        serde_json::to_writer(output.writer(), arguments)
            .map_err(|_| ServiceError::invalid("argument size"))?;
        encoded.shrink_to_fit();
        let size = encoded.len();
        let arguments = String::from_utf8(encoded).map_err(|_| refused())?;
        let store = self.deps.plugins.store().clone();
        let name = extension.to_owned();
        if Instant::now() >= target.deadline {
            return Err(queue::busy());
        }
        let (package, approved) = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            tokio::runtime::Handle::current().block_on(tests::DURING_READ.pause(owner));
            let (plugin, scope) = &approved;
            let Some(requested) = tool else {
                let Some(tools) = store.extension_tools(plugin, &name, &scope.approval.grants)
                else {
                    return Some((Package::Absent, approved));
                };
                return Some((Package::Tools(tools, Arc::clone(scope)), approved));
            };
            let component =
                store.extension_tool(plugin, &name, &scope.approval.grants, &requested)?;
            charge.shrink(component.len() + size);
            let call = Admission {
                target,
                scope: Arc::clone(scope),
                component,
                operation: json!({"op":"call-tool", "name":requested, "arguments_json":arguments}),
                version: None,
                charge,
            };
            Some((Package::Call(Box::new(call)), approved))
        })
        .await
        .map_err(|_| ServiceError::unavailable("extension read failed"))?
        .ok_or_else(refused)?;
        #[cfg(test)]
        tests::BEFORE_RECHECK.pause(owner).await;
        let (plugin, scope) = tokio::select! {
            biased;
            () = approved.1.retired.cancelled(), if target.binding.and_then(|binding| binding.selection).is_some() => return Err(refused()),
            result = self.approved_extension(ctx, target, extension, epoch, None) => result?,
        };
        if plugin != approved.0 || !Arc::ptr_eq(&scope, &approved.1) {
            return Err(refused());
        }
        if Instant::now() >= target.deadline {
            return Err(queue::busy());
        }
        Ok(package)
    }
}

pub(crate) struct CallerCheck<'a> {
    kernel: &'a Kernel,
    ctx: &'a RequestCtx,
    target: Target,
    scope: &'a ReleaseGate,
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
        action: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> Result<T, WorkerError> {
        tokio::select! {
            biased;
            () = self.withdrawn() => Err(WorkerError::Denied { may_have_run: false }),
            () = self.kernel.deps.shutdown.cancelled() => Err(WorkerError::Busy),
            () = tokio::time::sleep_until(self.target.deadline) => Err(WorkerError::Busy),
            result = self.guarded(action) => result,
        }
    }

    async fn guarded<T>(
        &self,
        mut action: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> Result<T, WorkerError> {
        let ctx = self.ctx;
        #[cfg(test)]
        tests::CALLER_READ.pause(self.target.id).await;
        let denied = WorkerError::Denied {
            may_have_run: false,
        };
        let Some(binding) = self.target.binding else {
            let flags = self.scope.panel.as_ref().ok_or(denied.clone())?;
            let lock = self.kernel.deps.plugins.selection_lock();
            let mut acquire = std::pin::pin!(lock.lock());
            return std::future::poll_fn(|cx| {
                let _guard = ready!(acquire.as_mut().poll(cx));
                acquire.set(lock.lock());
                if flags.iter().any(|flag| flag.load(Ordering::Acquire))
                    || ctx.cancel.is_cancelled()
                {
                    return Poll::Ready(Err(denied.clone()));
                }
                action(cx).map(Ok)
            })
            .await;
        };
        let epoch = match self.kernel.extension_authority(ctx, self.target).await {
            Ok(epoch) => Some(epoch),
            Err(error) if error.code == ErrorCode::ResourceExhausted => None,
            Err(_) => return Err(denied),
        };
        let mut retry = ToolRetry::default();
        let mut origin = Kernel::root_check(self.kernel.remote_control(), binding.root);
        let mut budget = root_budget(self.target);
        let mut released = std::pin::pin!(self.scope.released.notified());
        std::future::poll_fn(|cx| {
            let (_lock, marked) = ready!(budget(origin(cx), cx)).ok_or(WorkerError::Busy)?;
            let marked = marked.ok().flatten().ok_or_else(|| denied.clone())?;
            let target = self.target;
            #[cfg(test)]
            tests::ROOT_CHECKED.signal(self.target.id);
            let checked = retry.poll(cx, refused, |retry, cx| {
                target.check(self.kernel, ctx, retry, epoch, marked, |grant| {
                    let Some(gate) = self.scope.gate.try_lock() else {
                        if released.as_mut().poll(cx).is_ready() {
                            released.set(self.scope.released.notified());
                            cx.waker().wake_by_ref();
                        }
                        return Some(Poll::Pending);
                    };
                    let result =
                        (grant && !ctx.cancel.is_cancelled() && !self.scope.retired.is_cancelled())
                            .then(|| action(cx));
                    drop(gate);
                    self.scope.released.notify_waiters();
                    result
                })
            });
            match ready!(checked) {
                Ok(Ok(poll)) => poll.map(Ok),
                Ok(Err(error)) if error.code == ErrorCode::ResourceExhausted => {
                    Poll::Ready(Err(WorkerError::Busy))
                }
                Err(_) if self.scope.retired.is_cancelled() || ctx.cancel.is_cancelled() => {
                    Poll::Ready(Err(denied.clone()))
                }
                Err(error)
                    if error.code == ErrorCode::Unavailable
                        || epoch.is_none_or(|seen| !self.kernel.reach.authority_settled(seen)) =>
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
    #[cfg(test)] Arc<Notify>,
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
    backoff: Arc<queue::Backoff>,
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
            if cause != End::Stopped {
                running.backoff.failed(&running.attempt);
            }
            *slot = None;
        }
    }

    fn watch_end(&self, worker: &Worker, last: Instant) {
        let slot = Arc::downgrade(&self.0);
        let notice = worker.end_notice();
        #[cfg(test)]
        let waiting = Arc::clone(&self.3);
        tokio::spawn(async move {
            tokio::pin!(notice);
            let mut check_at = last + IDLE_LIMIT;
            let idle = loop {
                let ended = tokio::select! {
                    biased;
                    () = &mut notice => true,
                    () = tokio::time::sleep_until(check_at) => false,
                };
                let Some(slot) = slot.upgrade() else { return };
                let lock = slot.lock();
                #[cfg(test)]
                let mut lock = std::pin::pin!(lock);
                #[cfg(test)]
                let lock = std::future::poll_fn(|cx| {
                    let poll = lock.as_mut().poll(cx);
                    if !ended && poll.is_pending() {
                        waiting.notify_one();
                    }
                    poll
                });
                let mut slot = lock.await;
                // A job can replace this worker while the watcher waits for the lock.
                if ended || futures::FutureExt::now_or_never(notice.as_mut()).is_some() {
                    Self::remove_ended(&mut slot);
                    return;
                }
                let Some(running) = slot.as_ref() else { return };
                check_at = running.last + IDLE_LIMIT;
                if Instant::now() >= check_at {
                    if running.worker.end_cause().is_none() {
                        let deadline = check_at + CHECK_LIMIT;
                        match running.worker.plan_stop(Instant::now() >= deadline) {
                            Some(End::Stopped) => break slot.take(),
                            None => {
                                check_at = (Instant::now() + WATCH_INTERVAL).min(deadline);
                                continue;
                            }
                            Some(_) => {}
                        }
                    }
                    Self::remove_ended(&mut slot);
                    return;
                }
            };
            if let Some(idle) = idle {
                drop(idle.stores);
                idle.worker.stop().await;
            }
        });
    }

    fn watch(&self, key: Value, scope: &ReleaseGate) -> Store {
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
        let target = call.target;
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
            target,
            scope: &caller.scope,
        }
        .check_until(
            target
                .deadline
                .min(Instant::now() + fleet_protocol::extension::EXCHANGE_LIMIT),
        )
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
        let generation = call.target.binding.map_or(0, |bound| bound.generation);
        let key = json!({"session": generation, "activation": call.scope.activation});
        let request = json!({"op": "invoke", "scope": key, "operation": call.operation});
        let frame = json!({"id": u64::MAX, "request": request});
        if frame.to_string().len() >= fleet_protocol::extension::MAX_FRAME {
            return Err(WorkerError::InvalidInput);
        }
        let caller = CallerCheck {
            kernel: &job.kernel,
            ctx: &job.ctx,
            target: call.target,
            scope: &call.scope,
        };
        caller.check_until(job.deadline).await?;
        Self::remove_ended(&mut slot);
        let attempt = job.attempt;
        if let Some(reason) = attempt.failure.get() {
            return Err(reason.clone());
        }
        let backoff = &job.kernel.queue().backoff;
        if backoff.blocked(&attempt) {
            return Err(WorkerError::Busy);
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
                    let failed = match reason {
                        WorkerError::Start | WorkerError::Refused(_) => true,
                        WorkerError::Ended { cause, .. } => *cause != End::Stopped,
                        _ => false,
                    };
                    if failed && !job.kernel.deps.shutdown.is_cancelled() {
                        backoff.failed(&attempt);
                    }
                })?;
            let last = Instant::now();
            self.watch_end(&worker, last);
            slot.insert(Running {
                backoff: Arc::clone(backoff),
                last,
                attempt,
                worker,
                stores: Vec::new(),
            })
        };
        let result = if approval.id == state::CHECKLIST {
            state::edit(&mut running.worker, &caller, &key, &request, &call).await
        } else {
            self.exchange(running, caller, key, &request).await
        };
        if result
            .as_ref()
            .is_ok_and(|reply| reply["error"] != "protocol")
        {
            backoff.clear(&running.attempt);
        }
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
            if reply["error"] == "capacity" {
                return Err(WorkerError::Busy);
            }
            if reply["ok"] != true {
                return Err(WorkerError::Refused(reply));
            }
            running.stores.push(self.watch(key.clone(), caller.scope));
        }
        #[cfg(test)]
        {
            let id = caller.target.id;
            tests::BEFORE_WRITE.pause(id).await;
            running.worker.pause = Some(id);
        }
        let reply = running.worker.guarded(request, Some(&caller)).await?;
        #[cfg(test)]
        {
            let id = caller.target.id;
            if tests::socket::ERROR.is_on(id) {
                return Ok(json!({"output":{"tool":{"Err":"guest-output-marker"}}}));
            }
        }
        if reply["error"] == "trap" {
            running.stores.retain(|store| store.key != key);
        }
        #[cfg(test)]
        tests::AFTER_REPLY.pause(caller.target.id).await;
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "ext_scope_tests.rs"]
pub(crate) mod tests;
