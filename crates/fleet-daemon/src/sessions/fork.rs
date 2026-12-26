//! `fork_session`: a new session on a native fork of another's conversation.
//!
//! A fork copies one consistent point of the source into a new top-level
//! session in the same worktree, with the same harness and settings.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::acp_lifecycle::NativeKey;
use fleet_core::capabilities::HarnessSelection::DisableNativeSubagents;
use fleet_core::event::{Notice, Severity};
use fleet_core::model::{HarnessKind, NativeRef, PermissionMode, Session, SessionState};
use fleet_core::order::Place;
use fleet_core::{OperationId, SessionId};
use fleet_harness::acp::{ForkCommitCheck, ForkDiscard, ForkDiscardProof};
use fleet_harness::spi::ForkLaunch;
use fleet_harness::{CloseMode, HarnessError, HarnessSession};
use fleet_protocol::request::CreateSession;
use fleet_store::forks::{self, AcpDiscardChange, CommitFence};
use fleet_store::{StoreError, WriteCmd};
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

use super::create::ChoiceSource;
use super::env::Env;
use super::source_use::SourceHold;
use super::tabs::MAX_TITLE_CHARS;
use crate::ctx::RequestCtx;
use crate::error::{ServiceError, ServiceResult};
use crate::reach::{CallerAuthority, Reach, SendGuard};

/// Appended to the source's title.
const FORK_SUFFIX: &str = " (fork)";

const ATTEMPT_LIMIT: Duration = Duration::from_secs(120);
const WRITER_LIMIT: Duration = Duration::from_secs(5);
const RECONCILE_LIMIT: Duration = Duration::from_secs(10);
const CLEANUP_LIMIT: Duration = Duration::from_secs(30);

pub(super) fn requires_checkpoint(kind: HarnessKind, caps: &fleet_core::Capabilities) -> bool {
    kind != HarnessKind::Codex && (kind == HarnessKind::Acp || caps.fork)
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum NativeLaunch {
    #[default]
    NotInvoked,
    Opening,
    Started,
    RefusedBeforeStart,
}

#[derive(Default)]
struct AttemptState {
    holds: Vec<SourceHold>,
    handle: Option<Arc<dyn HarnessSession>>,
    abandoned: bool,
    registered: bool,
    registration_uncertain: bool,
    unconfirmed: bool,
    reconciled: bool,
    native_inflight: bool,
    native_launch: NativeLaunch,
    native_recording: Option<oneshot::Receiver<bool>>,
    copy_started: bool,
    reply: Option<oneshot::Sender<ServiceError>>,
    acp: Option<AcpForkStage>,
    acp_pin: Option<(OperationId, Arc<()>)>,
}

pub(super) struct AcpForkStage {
    pub(super) source: NativeKey,
    pub(super) attempt: OperationId,
    pub(super) eligible: ForkCommitCheck,
}

pub(super) struct ForkRequest {
    pub(super) source: SessionId,
    pub(super) source_native_id: Option<String>,
    pub(super) admission_deadline: Instant,
    pub(super) unconfirmed: oneshot::Sender<ServiceError>,
}

pub(super) struct ForkAttempt {
    pub(super) source: SessionId,
    pub(super) source_native_id: Option<String>,
    pub(super) child: SessionId,
    pub(super) fence: Arc<CommitFence>,
    deadline: Instant,
    cancel: CancellationToken,
    journaled: bool,
    state: Mutex<AttemptState>,
}

impl ForkAttempt {
    pub(super) fn new(
        request: ForkRequest,
        child: SessionId,
        cancel: CancellationToken,
        admitted_at: Instant,
        journaled: bool,
    ) -> Arc<Self> {
        let deadline = admitted_at + ATTEMPT_LIMIT;
        Arc::new(Self {
            source: request.source,
            source_native_id: request.source_native_id,
            child,
            fence: Arc::new(CommitFence::new(deadline)),
            deadline,
            cancel,
            journaled,
            state: Mutex::new(AttemptState {
                reply: Some(request.unconfirmed),
                ..AttemptState::default()
            }),
        })
    }

    pub(super) fn hold(&self, hold: SourceHold) {
        self.state.lock().holds.push(hold);
    }

    pub(super) fn stage_acp(&self, stage: AcpForkStage) -> Result<(), HarnessError> {
        let mut state = self.state.lock();
        if state.abandoned || self.fence.aborted() || state.acp.is_some() {
            return Err(HarnessError::Closed);
        }
        state.acp = Some(stage);
        Ok(())
    }

    pub(super) fn take_acp_stage(&self) -> Option<AcpForkStage> {
        self.state.lock().acp.take()
    }

    pub(super) fn pin_acp(&self, attempt: OperationId, pin: Arc<()>) {
        self.state.lock().acp_pin = Some((attempt, pin));
    }

    pub(super) fn unpin_acp(&self, attempt: OperationId) {
        self.state.lock().acp_pin.take_if(|pin| pin.0 == attempt);
    }

    pub(super) async fn run<T>(
        self: &Arc<Self>,
        env: &Arc<Env>,
        operation: impl Future<Output = ServiceResult<T>>,
    ) -> ServiceResult<T> {
        let result = {
            tokio::pin!(operation);
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => {
                    self.fence.abort();
                    if self.state.lock().copy_started {
                        operation.await
                    } else {
                        Err(ServiceError::unavailable("fork was cancelled before registration"))
                    }
                }
                () = self.fence.wait_aborted() => {
                    if self.state.lock().copy_started {
                        operation.await
                    } else {
                        Err(ServiceError::conflict("fork was cancelled before registration"))
                    }
                }
                result = &mut operation => result,
                () = sleep_until(self.deadline) => {
                    self.fence.abort();
                    if self.state.lock().copy_started {
                        operation.await
                    } else {
                        Err(ServiceError::unavailable("fork deadline elapsed before registration"))
                    }
                }
            }
        };
        self.fence.abort();
        self.release(env);
        if result.is_err() {
            let (abandoned, needs_cleanup, handle) = {
                let mut state = self.state.lock();
                state.abandoned = !state.registered;
                (
                    state.abandoned,
                    !state.registered && !state.registration_uncertain && !state.native_inflight,
                    state.handle.take(),
                )
            };
            if abandoned && let Some(hooks) = env.hooks() {
                hooks.open_failed(self.child);
            }
            if needs_cleanup {
                if Instant::now() >= self.deadline + WRITER_LIMIT {
                    let attempt = Arc::clone(self);
                    let env = Arc::clone(env);
                    tokio::spawn(async move {
                        attempt.cleanup(&env, handle).await;
                    });
                } else {
                    self.cleanup(env, handle).await;
                }
            }
        }
        result
    }

    pub(super) async fn open_native(
        self: &Arc<Self>,
        env: &Arc<Env>,
        route_permit: Option<OwnedSemaphorePermit>,
        open: impl Future<Output = Result<Arc<dyn HarnessSession>, HarnessError>> + Send + 'static,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let attempt = Arc::clone(self);
        let env = Arc::clone(env);
        {
            let mut state = self.state.lock();
            state.native_inflight = true;
            state.native_launch = NativeLaunch::Opening;
        }
        tokio::spawn(async move {
            let result = {
                tokio::pin!(open);
                let opened = timeout_at(attempt.deadline + CLEANUP_LIMIT, &mut open).await;
                drop(route_permit);
                match opened {
                    Ok(result) => {
                        if let Err(error) = &result {
                            let mut state = attempt.state.lock();
                            if matches!(error, HarnessError::AuthorityChanged) {
                                // The adapter refused before it sent the fork request.
                                state.native_launch = NativeLaunch::NotInvoked;
                            } else if state.native_launch == NativeLaunch::Opening {
                                state.native_launch = NativeLaunch::RefusedBeforeStart;
                            }
                        }
                        result
                    }
                    Err(_) => attempt.finish_recording_native(open).await,
                }
            };
            let abandoned = {
                let mut state = attempt.state.lock();
                state.native_inflight = false;
                if !state.abandoned
                    && let Ok(handle) = &result
                {
                    state.handle = Some(Arc::clone(handle));
                }
                state.abandoned
            };
            if abandoned {
                attempt.cleanup(&env, result.ok()).await;
                return Err(HarnessError::Closed);
            }
            result
        })
        .await
        .map_err(|_| HarnessError::Closed)?
    }

    pub(super) fn process_started(&self) {
        self.state.lock().native_launch = NativeLaunch::Started;
    }

    pub(super) async fn record_adapter_native(
        &self,
        env: &Env,
        native: NativeRef,
    ) -> Result<(), HarnessError> {
        let (recording, done) = oneshot::channel();
        self.state.lock().native_recording = Some(done);
        let result = record_native_fork(env, self.child, native)
            .await
            .map_err(|error| HarnessError::Unavailable(error.message));
        let _ = recording.send(result.is_ok());
        result
    }

    async fn finish_recording_native(
        &self,
        mut open: Pin<&mut impl Future<Output = Result<Arc<dyn HarnessSession>, HarnessError>>>,
    ) -> Result<Arc<dyn HarnessSession>, HarnessError> {
        let recording = self.state.lock().native_recording.take();
        let elapsed = HarnessError::Timeout("fork open");
        let Some(mut recording) = recording else {
            return Err(elapsed);
        };
        match recording.try_recv() {
            Ok(false) => (),
            Err(oneshot::error::TryRecvError::Empty) => tokio::select! {
                result = &mut open => return result,
                _ = &mut recording => (),
            },
            Ok(true) | Err(oneshot::error::TryRecvError::Closed) => return Err(elapsed),
        }
        timeout(CLEANUP_LIMIT, open).await.unwrap_or(Err(elapsed))
    }

    async fn cleanup(&self, env: &Env, handle: Option<Arc<dyn HarnessSession>>) {
        let native_launch = self.state.lock().native_launch;
        // ACP records its intent, which sets this pin, before it sends the fork request.
        let unsent = self.journaled && self.state.lock().acp_pin.is_none();
        let cleaned = timeout(CLEANUP_LIMIT, async {
            if let Some(handle) = &handle {
                if self.journaled {
                    handle.detach_unpublished_acp_fork().await;
                } else {
                    let (recorded, stopped) = tokio::join!(
                        record_native_fork(env, self.child, handle.native_ref()),
                        handle.close(CloseMode::Stop),
                    );
                    if recorded.is_err() || stopped.is_err() {
                        return;
                    }
                }
            }
            let child = self.child;
            if self.journaled && env.store().flush().await.is_err() {
                return;
            }
            match env.store().read(move |conn| forks::reservation(conn, child)).await {
                Ok(Some(mut reservation)) => {
                    if reservation.acp_late_cleanup {
                        return;
                    }
                    if reservation.source.harness.kind == HarnessKind::Claude
                        && let Some(handle) = &handle
                        && let Some(native) = handle.native_ref().id
                        && reservation.native.as_ref().and_then(|record| record.id.as_ref()) == Some(&native)
                        && reservation.source.native.id.as_ref() != Some(&native)
                        && handle.wait_history_process_exit().await
                    {
                        if let Err(error) = env.store().write(WriteCmd::ConfirmForkReap(child, native)).await {
                            tracing::warn!(session = %child, %error, "could not record fork reap proof");
                            return;
                        }
                        reservation.reap_confirmed = true;
                    }
                    let no_launch = unsent
                        || native_launch == NativeLaunch::NotInvoked
                        || (reservation.source.harness.kind == HarnessKind::Claude
                            && native_launch == NativeLaunch::RefusedBeforeStart);
                    if (reservation.acp_cleanup_owned || !no_launch)
                        && let Err(error) = env.discard_native_fork(&reservation).await
                    {
                        tracing::warn!(session = %child, %error, "native fork cleanup is pending");
                        return;
                    }
                    if reservation.acp_cleanup_owned {
                        return;
                    }
                }
                Ok(None) => (),
                Err(error) => {
                    tracing::warn!(session = %child, %error, "could not read the fork reservation");
                    return;
                }
            }
            if let Err(error) = env.store().write(WriteCmd::Batch(vec![
                WriteCmd::DeleteSession(self.child),
                WriteCmd::FinishFork(self.child),
            ])).await {
                tracing::warn!(session = %self.child, %error, "could not discard the fork reservation");
            }
            env.index.forget_claims(self.child);
        }).await;
        if cleaned.is_err() {
            tracing::warn!(session = %self.child, "fork cleanup did not finish");
        }
    }

    fn release(&self, env: &Arc<Env>) {
        let (holds, unconfirmed, reconciled, registered, registration_uncertain) = {
            let mut state = self.state.lock();
            (
                std::mem::take(&mut state.holds),
                std::mem::take(&mut state.unconfirmed),
                std::mem::take(&mut state.reconciled),
                state.registered,
                state.registration_uncertain,
            )
        };
        drop(holds);
        self.notice_ready(env);
        if unconfirmed {
            env.source_uses.set_fork_unconfirmed(self.source, false);
        }
        if reconciled {
            let (code, text) = if registered {
                ("fork_registered", "Fork commit confirmed; child registered")
            } else if registration_uncertain {
                (
                    "fork_registration_unconfirmed",
                    "Fork copy confirmed; child registration could not be confirmed",
                )
            } else {
                (
                    "fork_not_registered",
                    "Fork reconciliation ended; no child was registered",
                )
            };
            fork_notice(env, self.source, code, text);
        }
    }

    pub(super) fn release_holds(&self, env: &Arc<Env>) {
        let holds = std::mem::take(&mut self.state.lock().holds);
        drop(holds);
        self.notice_ready(env);
    }

    fn notice_ready(&self, env: &Arc<Env>) {
        if env.source_uses.take_ready_notice(self.source) {
            fork_notice(
                env,
                self.source,
                "fork_send_ready",
                "The source is ready for the person's reserved send",
            );
        }
    }

    fn registered(&self, env: &Arc<Env>) {
        let mut state = self.state.lock();
        state.registered = true;
        state.handle = None;
        drop(state);
        env.counters
            .total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.release(env);
    }

    pub(super) async fn register(
        &self,
        env: &Arc<Env>,
        cmd: WriteCmd,
        guard: Option<&SendGuard>,
    ) -> ServiceResult<()> {
        let authority = if let Some(guard) = guard {
            let credentials = &env.deps.credentials;
            let generation = credentials
                .settled_check(|| guard())
                .await
                .map_err(ServiceError::not_sent)?;
            Some(credentials.fork_authority(generation))
        } else {
            None
        };
        let deadline = Instant::now() + WRITER_LIMIT;
        let fence = Arc::new(CommitFence::new(deadline));
        #[cfg(feature = "test-support")]
        if let Some(pause) = env.fork_commit_pauses.lock().remove(&self.source) {
            fence.set_pause(pause);
        }
        let write = env.store().write_fork(cmd, Arc::clone(&fence), authority);
        tokio::pin!(write);
        let wait_again = match timeout_at(deadline, &mut write).await {
            Ok(Ok(_)) => {
                self.registered(env);
                return Ok(());
            }
            Ok(result @ Err(_)) if !matches!(result, Err(StoreError::Closed)) => {
                return fork_write_result(self.source, result);
            }
            Ok(Err(_)) => false,
            Err(_) => true,
        };
        let response = ServiceError::unavailable("the fork's registration was not confirmed");
        if fence.abort() || fence.aborted() {
            return Err(response);
        }
        if wait_again {
            match timeout(RECONCILE_LIMIT, &mut write).await {
                Ok(Ok(_)) => {
                    self.registered(env);
                    return Ok(());
                }
                Ok(result @ Err(_)) if !matches!(result, Err(StoreError::Closed)) => {
                    return fork_write_result(self.source, result);
                }
                _ => (),
            }
        }
        let id = self.child;
        let finished = fence.finished();
        let registered = timeout(
            WRITER_LIMIT,
            env.store()
                .read(move |conn| Ok(fleet_store::sessions::get(conn, id)?.is_some())),
        )
        .await;
        if matches!(registered, Ok(Ok(true))) {
            self.registered(env);
            Ok(())
        } else {
            self.state.lock().registration_uncertain =
                !finished || !matches!(registered, Ok(Ok(false)));
            Err(response)
        }
    }

    pub(super) async fn copy(
        &self,
        env: &Arc<Env>,
        cmd: WriteCmd,
        guard: Option<&SendGuard>,
        acp: Option<ForkCommitCheck>,
    ) -> ServiceResult<()> {
        let authority = if let Some(guard) = guard {
            let credentials = &env.deps.credentials;
            let generation = credentials.settled_check(|| guard()).await?;
            Some(credentials.fork_authority(generation))
        } else {
            None
        };
        let authority = match acp {
            Some(claim) => Some(authority.unwrap_or_default().with_acp(claim)),
            None => authority,
        };
        self.state.lock().copy_started = true;
        #[cfg(feature = "test-support")]
        if let Some(pause) = env.fork_commit_pauses.lock().remove(&self.source) {
            self.fence.set_pause(pause);
        }
        let write = env
            .store()
            .write_fork(cmd, Arc::clone(&self.fence), authority);
        tokio::pin!(write);
        let wait = async {
            tokio::select! {
                result = &mut write => result,
                () = self.cancel.cancelled() => {
                    self.fence.abort();
                    timeout(WRITER_LIMIT, &mut write).await.unwrap_or(Err(StoreError::Closed))
                },
                () = self.fence.wait_aborted() =>
                    timeout(WRITER_LIMIT, &mut write).await.unwrap_or(Err(StoreError::Closed)),
            }
        };
        match timeout_at(self.deadline + WRITER_LIMIT, wait).await {
            Ok(Err(StoreError::Closed)) | Err(_) => (),
            Ok(result) => return fork_write_result(self.source, result),
        }

        let response = ServiceError::unavailable(
            "fork commit unconfirmed; the copy may have committed but registration is not confirmed",
        );
        {
            let mut state = self.state.lock();
            state.unconfirmed = true;
            state.reconciled = true;
            env.source_uses.set_fork_unconfirmed(self.source, true);
            if let Some(reply) = state.reply.take() {
                let _ = reply.send(response.clone());
            }
        }
        fork_notice(
            env,
            self.source,
            "fork_commit_unconfirmed",
            "Fork commit unconfirmed; checking the store",
        );
        let child = self.child;
        let receipt = timeout(RECONCILE_LIMIT, async {
            loop {
                let finished = self.fence.aborted() || self.fence.finished();
                match env.store().fork_committed(child).await {
                    Ok(true) => return true,
                    Ok(false) if finished => return false,
                    _ => (),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await;
        match receipt {
            Ok(true) => {
                self.state.lock().unconfirmed = false;
                env.source_uses.set_fork_unconfirmed(self.source, false);
                Ok(())
            }
            Ok(false) => Err(ServiceError::conflict(
                "fork was discarded before registration",
            )),
            Err(_) => Err(response),
        }
    }
}

pub(super) async fn record_native_fork(
    env: &Env,
    child: SessionId,
    native: NativeRef,
) -> ServiceResult<()> {
    let result = env
        .store()
        .write(WriteCmd::RecordForkNative(child, native))
        .await?;
    if result.rows != 1 {
        return Err(ServiceError::conflict(
            "the fork reservation is no longer available",
        ));
    }
    Ok(())
}

pub(super) async fn confirm_discarded_fork(
    env: &Env,
    child: SessionId,
    native: NativeRef,
) -> ServiceResult<()> {
    let id = native
        .id
        .ok_or_else(|| ServiceError::conflict("missing discarded child identity"))?;
    env.store()
        .write(WriteCmd::Batch(vec![
            WriteCmd::FinishDiscardedFork(child, id),
            WriteCmd::DeleteSession(child),
        ]))
        .await?;
    env.index.forget_claims(child);
    Ok(())
}

fn fork_notice(env: &Arc<Env>, source: SessionId, code: &'static str, message: &'static str) {
    let env = Arc::clone(env);
    tokio::spawn(async move {
        let _ = timeout(
            Duration::from_secs(1),
            env.post_notice(
                source,
                Notice {
                    severity: Severity::Info,
                    code: code.into(),
                    message: message.into(),
                    limit: None,
                    compaction: None,
                },
            ),
        )
        .await;
    });
}

fn fork_write_result(
    source: SessionId,
    written: fleet_store::Result<fleet_store::WriteOutcome>,
) -> ServiceResult<()> {
    written
        .map(|_| ())
        .map_err(|error| fork_store_error(source, error))
}

pub(super) fn fork_store_error(source: SessionId, error: StoreError) -> ServiceError {
    match error {
        StoreError::GuardRefused => ServiceError::new(
            fleet_protocol::error::ErrorCode::Unauthorized,
            format!("fork authorization for session {source} changed before saving; retry"),
        )
        .not_sent(),
        StoreError::Refused(reason) => ServiceError::conflict(reason),
        error => ServiceError::from(error),
    }
}

/// "<title> (fork)", within the title limit; a fork of a fork is not
/// suffixed twice.
fn fork_title(title: &str) -> CompactString {
    if title.ends_with(FORK_SUFFIX) {
        return title.into();
    }
    let room = MAX_TITLE_CHARS - FORK_SUFFIX.len();
    let mut out: CompactString = title.chars().take(room).collect();
    out.push_str(FORK_SUFFIX);
    out
}

/// Why `source` cannot be forked, given whether its harness can fork and
/// whether it has a finished turn.
fn refusal(source: &Session, can_fork: bool, has_history: bool) -> Option<ServiceError> {
    if !can_fork {
        return Some(ServiceError::unsupported(format!(
            "the {} harness cannot fork a session",
            super::create::harness_name(&source.harness)
        )));
    }
    if source.parent.is_some() {
        return Some(ServiceError::conflict(
            "only top-level sessions can be forked, not delegates",
        ));
    }
    if source.hidden {
        return Some(ServiceError::conflict(
            "the session's tab is closed; reopen it to fork it",
        ));
    }
    match source.state {
        SessionState::Idle | SessionState::Parked | SessionState::Stopped => {}
        SessionState::Running { .. } | SessionState::AwaitingApproval { .. } => {
            return Some(ServiceError::conflict(
                "a turn is running; fork once it ends",
            ));
        }
        SessionState::Starting => {
            return Some(ServiceError::conflict("the session is still starting"));
        }
        SessionState::Failed { .. } => {
            return Some(ServiceError::conflict("a failed session cannot be forked"));
        }
    }
    if !has_history || source.native.id.is_none() {
        return Some(ServiceError::unsupported(
            "the session has no history to fork yet",
        ));
    }
    None
}

impl Env {
    pub(super) async fn recover_acp_fork(
        self: &Arc<Self>,
        child: SessionId,
        attempt: OperationId,
    ) -> ServiceResult<()> {
        let Some(receipt) = timeout(
            WRITER_LIMIT,
            self.store()
                .read(move |conn| forks::reservation(conn, child)),
        )
        .await
        .map_err(|_| ServiceError::unavailable("ACP fork receipt read timed out"))??
        .filter(|receipt| receipt.acp_cleanup_owned && receipt.acp_fork_attempt == Some(attempt)) else {
            return Ok(());
        };
        let settlement_only = receipt.reap_confirmed
            || timeout(
                WRITER_LIMIT,
                self.store().read(move |conn| {
                    Ok(forks::acp_discard_receipt(conn, child, attempt)?
                        .is_some_and(|receipt| receipt.dispatch.is_some()))
                }),
            )
            .await
            .map_err(|_| ServiceError::unavailable("ACP fork proof read timed out"))??;
        let cleaned = timeout(CLEANUP_LIMIT, self.discard_native_fork(&receipt)).await;
        timeout(WRITER_LIMIT, async {
            if !settlement_only && !matches!(cleaned, Ok(Ok(()))) {
                self.store().flush().await?;
            }
            let (active, retained) = self.store().read(move |conn| {
                Ok((forks::acp_discard_receipt(conn, child, attempt)?, forks::reservation(conn, child)?.is_some()))
            }).await?;
            if let Some(active) = active {
                if settlement_only || matches!(cleaned, Ok(Ok(()))) || active.dispatch.is_some() {
                    return Ok(());
                }
                let reported_unsupported = matches!(cleaned, Ok(Err(error)) if error.code == fleet_protocol::error::ErrorCode::Unsupported);
                if reported_unsupported {
                    self.acp_attempts.remember_fork_unsupported(&active.target, attempt);
                }
                let change = if reported_unsupported || self.acp_attempts.fork_unsupported(&active.target, attempt) {
                    AcpDiscardChange::Unsupported(None)
                } else {
                    AcpDiscardChange::PreDispatchFailure(None)
                };
                self.change_fork_discard(child, attempt, active.target, change).await?;
                if self.store().read(move |conn| forks::acp_discard_active(conn, attempt)).await? {
                    return Ok(());
                }
            }
            let text = if retained {
                "An unpublished ACP fork could not be discarded; check ACP fences"
            } else {
                "An unpublished fork was discarded by ACP recovery"
            };
            fork_notice(self, receipt.source.id, "fork_not_registered", text);
            Ok(())
        }).await.map_err(|_| ServiceError::unavailable("ACP fork settlement timed out"))?
    }

    pub(super) async fn change_fork_discard(
        &self,
        child: SessionId,
        attempt: OperationId,
        target: NativeKey,
        change: AcpDiscardChange,
    ) -> ServiceResult<()> {
        self.store()
            .write(WriteCmd::ChangeAcpForkDiscard {
                child,
                attempt,
                target,
                change,
            })
            .await?;
        Ok(())
    }

    async fn discard_checked_fork(
        &self,
        reservation: &forks::Reservation,
        native: &NativeRef,
        attempt: OperationId,
    ) -> ServiceResult<()> {
        let child = reservation.child;
        let Some(receipt) = self
            .store()
            .read(move |conn| forks::acp_discard_receipt(conn, child, attempt))
            .await?
        else {
            return Ok(());
        };
        if reservation.reap_confirmed {
            return confirm_discarded_fork(self, child, native.clone()).await;
        }
        let target = receipt.target;
        if let Some(dispatch) = receipt.dispatch {
            let change = match self
                .acp_attempts
                .fork_discard_proof(&target, attempt, dispatch)
            {
                Some(ForkDiscardProof::Confirmed) => {
                    return confirm_discarded_fork(self, child, native.clone()).await;
                }
                Some(ForkDiscardProof::NotDispatched) => {
                    AcpDiscardChange::PreDispatchFailure(Some(dispatch))
                }
                Some(ForkDiscardProof::Unsupported) => {
                    AcpDiscardChange::Unsupported(Some(dispatch))
                }
                None => AcpDiscardChange::OutcomeUnknown(dispatch),
            };
            return self
                .change_fork_discard(child, attempt, target, change)
                .await;
        }
        if self.acp_attempts.fork_unsupported(&target, attempt) {
            return self
                .change_fork_discard(child, attempt, target, AcpDiscardChange::Unsupported(None))
                .await;
        }

        let source = &reservation.source;
        let driver = self.driver_for(HarnessKind::Acp)?;
        let prepared =
            super::endpoint::prepare(self, source.endpoint, true, &source.harness, None).await?;
        let check_open =
            super::open::recovery_open_check(&self.deps.config.agent_build, prepared.as_ref());
        let endpoint = match prepared {
            Some(prepared) => Some(
                self.deps
                    .endpoints
                    .activate(prepared, child, source.parent)
                    .await?,
            ),
            None => None,
        };
        let journal = super::acp::Journal::fork_cleanup(self, child);
        let dispatch = OperationId::new();
        let result = driver
            .discard_acp_fork(
                source,
                native,
                ForkLaunch {
                    endpoint: endpoint.as_ref().map(|route| &route.endpoint),
                    env: &super::open::agent_launch_env(self),
                    env_inherit: &self.deps.config.agent_build.env_inherit(),
                    check_open,
                },
                ForkDiscard {
                    journal: &journal,
                    target: &target,
                    attempt,
                    dispatch,
                },
            )
            .await;
        match result {
            Ok(()) => confirm_discarded_fork(self, child, native.clone()).await,
            Err(HarnessError::Unsupported(_)) => {
                let begun = matches!(
                    self.acp_attempts
                        .fork_discard_proof(&target, attempt, dispatch),
                    Some(ForkDiscardProof::Unsupported)
                );
                if !begun {
                    self.acp_attempts
                        .remember_fork_unsupported(&target, attempt);
                }
                self.change_fork_discard(
                    child,
                    attempt,
                    target,
                    AcpDiscardChange::Unsupported(begun.then_some(dispatch)),
                )
                .await
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) async fn discard_native_fork(
        &self,
        reservation: &forks::Reservation,
    ) -> ServiceResult<()> {
        if reservation.source.harness.kind == HarnessKind::Acp && !reservation.acp_cleanup_owned {
            return Err(ServiceError::conflict(
                "ACP fork child ownership is not confirmed",
            ));
        }
        if let Some(native) = reservation
            .native
            .as_ref()
            .filter(|native| native.id.is_some())
        {
            let source = &reservation.source;
            if native.id.is_some() && native.id == source.native.id {
                return Err(ServiceError::conflict(
                    "fork child identity matches the source",
                ));
            }
            if source.harness.kind == HarnessKind::Acp {
                let attempt = reservation.acp_fork_attempt.ok_or_else(|| {
                    ServiceError::conflict("ACP fork child ownership is not confirmed")
                })?;
                return self
                    .discard_checked_fork(reservation, native, attempt)
                    .await;
            }
            if source.harness.kind == HarnessKind::Claude && reservation.reap_confirmed {
                return Ok(());
            }
            let driver = self.driver_for(source.harness.kind)?;
            let prepared = if source.harness.kind == HarnessKind::Codex {
                super::endpoint::prepare(self, source.endpoint, true, &source.harness, None).await?
            } else {
                None
            };
            let check_open =
                super::open::recovery_open_check(&self.deps.config.agent_build, prepared.as_ref());
            let launch_env = super::open::agent_launch_env(self);
            let endpoint = match prepared {
                Some(prepared) => Some(
                    self.deps
                        .endpoints
                        .activate(prepared, reservation.child, source.parent)
                        .await?,
                ),
                None => None,
            };
            driver
                .discard_fork(
                    source,
                    native,
                    ForkLaunch {
                        endpoint: endpoint.as_ref().map(|route| &route.endpoint),
                        env: &launch_env,
                        env_inherit: &self.deps.config.agent_build.env_inherit(),
                        check_open,
                    },
                )
                .await?;
        } else {
            return Err(ServiceError::conflict(
                "native fork child identity is not confirmed",
            ));
        }
        Ok(())
    }

    pub(super) async fn recover_fork_reservations(
        self: &Arc<Self>,
        previous_children_gone: bool,
    ) -> ServiceResult<()> {
        let reservations = timeout(
            CLEANUP_LIMIT,
            self.store().read(forks::unproved_reservations),
        )
        .await
        .map_err(|_| ServiceError::unavailable("could not read pending fork reservations"))??;
        if reservations.is_empty() {
            return Ok(());
        }
        let env = Arc::clone(self);
        tokio::spawn(async move {
            futures::stream::iter(reservations)
            .for_each_concurrent(4, |reservation| {
                let env = Arc::clone(&env);
                async move {
                    let child = reservation.child;
                    let source = reservation.source.id;
                    let result = timeout(CLEANUP_LIMIT, async {
                        if reservation.source.harness.kind == HarnessKind::Acp {
                            return Err(ServiceError::conflict(
                                "ACP fork child ownership is not confirmed",
                            ));
                        }
                        env.store().write(WriteCmd::DeleteSession(child)).await?;
                        env.index.forget_claims(child);
                        if reservation.source.harness.kind != HarnessKind::Claude
                            || !previous_children_gone
                        {
                            env.discard_native_fork(&reservation).await?;
                        }
                        env.store().write(WriteCmd::FinishFork(child)).await?;
                        Ok::<_, ServiceError>(())
                    })
                    .await;
                    let text = if matches!(result, Ok(Ok(()))) {
                        "An unpublished fork was discarded after restart"
                    } else {
                        "An unpublished fork was not registered; native cleanup is still pending"
                    };
                    fork_notice(&env, source, "fork_not_registered", text);
                }
            })
            .await;
        });
        Ok(())
    }

    pub(super) async fn write_fork(
        &self,
        source: SessionId,
        command: WriteCmd,
        guard: Option<&SendGuard>,
    ) -> ServiceResult<()> {
        let written = if let Some(guard) = guard {
            let credentials = &self.deps.credentials;
            let generation = credentials
                .settled_check(|| guard())
                .await
                .map_err(ServiceError::not_sent)?;
            let epoch = credentials.authority_epoch(generation);
            let write = self.store().write_if(command, move || epoch.is_current());
            #[cfg(feature = "test-support")]
            let write = async {
                tokio::pin!(write);
                tokio::select! {
                    biased;
                    result = &mut write => result,
                    () = self.fork_write_pause.pause(source) => write.await,
                }
            };
            write.await
        } else {
            self.store().write(command).await
        };
        fork_write_result(source, written)
    }

    /// The mode that the source of a fork has now.
    pub(super) async fn source_mode(&self, source: SessionId) -> ServiceResult<PermissionMode> {
        let read = async {
            #[cfg(feature = "test-support")]
            self.fork_held_pause.pause(source).await;
            self.get_session(source).await
        };
        let late = |_| ServiceError::unavailable("reading the source of the fork took too long");
        let row = timeout(WRITER_LIMIT, read).await.map_err(late)?;
        row.map(|row| row.reopen_mode())
    }

    /// Refuses a fork in `mode` that is above its source now.
    pub(super) async fn check_fork_mode(
        &self,
        source: SessionId,
        mode: PermissionMode,
    ) -> ServiceResult<()> {
        if mode.within(self.source_mode(source).await?) {
            return Ok(());
        }
        Err(ServiceError::conflict(
            "the source got a lower permission mode; retry the fork",
        ))
    }

    /// `caller`, and then [`Env::check_fork_mode`].
    pub(super) fn fork_mode_guard(
        self: &Arc<Self>,
        source: SessionId,
        mode: PermissionMode,
        caller: SendGuard,
    ) -> SendGuard {
        let env = Arc::clone(self);
        Arc::new(move || {
            let env = Arc::clone(&env);
            let caller = caller();
            Box::pin(async move {
                caller.await?;
                env.check_fork_mode(source, mode).await
            })
        })
    }

    pub(super) async fn fork_session(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        id: SessionId,
    ) -> ServiceResult<Session> {
        self.fork_session_inner(ctx, id, None, false).await
    }

    pub(super) async fn fork_session_with_authority(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        id: SessionId,
        reach: &Arc<Reach>,
        authority: &CallerAuthority,
    ) -> ServiceResult<Session> {
        self.fork_session_inner(ctx, id, Some((reach, authority)), false)
            .await
    }

    pub(super) async fn fork_fresh_history(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        id: SessionId,
    ) -> ServiceResult<Session> {
        self.fork_session_inner(ctx, id, None, true).await
    }

    async fn fork_session_inner(
        self: &Arc<Self>,
        ctx: &RequestCtx,
        id: SessionId,
        authority: Option<(&Arc<Reach>, &CallerAuthority)>,
        fresh: bool,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        let admission_deadline = super::create::deadline_of(ctx);
        let prepare = async {
            let repair_hold = if fresh {
                Some(self.source_uses.repair(id).await?)
            } else {
                None
            };
            let source = self.get_session(id).await?;
            // Not a higher mode that only the agent reported.
            let mode = source.reopen_mode();
            let mut guard: Option<SendGuard> = None;
            if let Some((reach, authority)) = authority {
                Reach::check_mode(authority, mode, &format!("fork session {id}"))?;
                if !ctx.caller.is_person() {
                    let reach = Arc::clone(reach);
                    let caller = ctx.caller.clone();
                    guard = Some(Arc::new(move || {
                        let reach = Arc::clone(&reach);
                        let caller = caller.clone();
                        Box::pin(async move {
                            let authority = reach.authority(&caller).await;
                            Reach::check_mode(&authority, mode, &format!("fork session {id}"))
                        })
                    }));
                }
            }
            self.check_harness_launch(&source.harness, ctx.caller.open_origin())?;
            let codex = source.harness.kind == HarnessKind::Codex;
            if !codex {
                self.reconcile_dispatch_blocks(id).await;
            }
            if !fresh {
                self.source_uses.settled(id)?;
            }
            let driver = self.driver_for(source.harness.kind)?;
            let (has_history, pending, fenced) = self
                .store()
                .read(move |conn| {
                    Ok((
                        fleet_store::turns::any(conn, id)?,
                        (fresh || !codex) && forks::pending_checkpoint(conn, id)?,
                        fleet_store::dispatch_repair::fenced(conn, id)?,
                    ))
                })
                .await?;
            if fresh {
                if !fenced
                    || pending
                    || self.source_uses.history_uncertain(id)
                    || !self.source_uses.dispatch_blocks(id).is_empty()
                    || source.hidden
                    || source.state.is_busy()
                    || matches!(source.state, SessionState::Starting)
                {
                    return Err(ServiceError::conflict(
                        "a fresh-history fork requires a repaired source with no other unsettled history",
                    ));
                }
            } else {
                let can_fork = driver.capabilities(source.harness.agent.as_deref()).fork;
                if fenced || !codex && pending {
                    return Err(ServiceError::conflict(format!(
                        "session {id} has unsettled native history"
                    )));
                }
                if let Some(refused) = refusal(&source, can_fork, has_history) {
                    return Err(refused);
                }
            }
            // A cwd-only source is matched to its checkout by path: refuse when a
            // later task reused that checkout. The hold is kept until the fork
            // holds the checkout itself, so no reuse can slip in between.
            let checkout_hold = if source.worktree_id.is_none() {
                let (hold, _) = self.hold_for_cwd(&source.cwd).await?;
                self.refuse_reused_checkout(&hold, &source, false).await?;
                Some(hold)
            } else {
                None
            };
            // Copy ordinary choices only. At admission the fork gets the project's
            // current extension approvals, not the source session's decisions.
            let selection = self
                .deps
                .plugins
                .session_selection(id)
                .await?
                .map(|record| record.selection)
                .unwrap_or_default();
            let req = CreateSession {
                labels: fleet_core::session_labels::SessionLabels::default(),
                select: source
                    .select
                    .filter(|choice| fresh && matches!(**choice, DisableNativeSubagents(_))),
                harness: source.harness.clone(),
                worktree: source.worktree_id,
                cwd: source.worktree_id.is_none().then(|| source.cwd.clone()),
                model: fresh.then_some(source.model).flatten(),
                reasoning_effort: fresh.then_some(source.reasoning_effort).flatten(),
                speed: (fresh && source.speed != fleet_core::SessionSpeed::Normal)
                    .then_some(source.speed),
                permission_mode: Some(mode),
                endpoint: fresh.then_some(source.endpoint).flatten(),
                no_endpoint: !fresh || source.endpoint.is_none(),
                title: Some(fork_title(&source.title)),
                initial_prompt: None,
                plugins: Some(selection.enabled),
                mcp_servers: Some(selection.mcp_servers),
                disabled_skills: selection.disabled_skills,
            };
            Ok::<_, ServiceError>((
                (
                    req,
                    ChoiceSource::Stored {
                        source: id,
                        root: source.root,
                        deadline: admission_deadline,
                    },
                ),
                driver,
                guard,
                checkout_hold,
                source.native.id,
                repair_hold,
            ))
        };
        let (req, driver, guard, _source_hold, native_id, _repair_hold) =
            timeout_at(admission_deadline, prepare)
                .await
                .map_err(|_| {
                    ServiceError::unavailable("fork preflight did not finish in time")
                })??;
        let created = if fresh {
            self.create_session(ctx, req).await?
        } else {
            self.create_fork(ctx, req, driver, (id, native_id), guard, admission_deadline)
                .await?
        };
        if !fresh && created.worktree_id.is_some() {
            // New tabs open at the end; a fork belongs beside its source.
            // The fork exists either way, so a failed move is only logged.
            if !matches!(
                timeout(
                    WRITER_LIMIT,
                    self.move_session(created.id, id, Place::After)
                )
                .await,
                Ok(Ok(()))
            ) {
                tracing::warn!(session = %created.id, source = %id, "could not place a fork beside its source");
            }
            if let Ok(Ok(updated)) = timeout(WRITER_LIMIT, self.get_session(created.id)).await {
                return Ok(updated);
            }
        }
        tracing::info!(session = %created.id, source = %id, "forked a session");
        Ok(created)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_get_one_suffix_within_the_limit() {
        assert_eq!(fork_title("Fix login"), "Fix login (fork)");
        assert_eq!(fork_title("Fix login (fork)"), "Fix login (fork)");
        let long = "x".repeat(MAX_TITLE_CHARS);
        let title = fork_title(&long);
        assert_eq!(title.chars().count(), MAX_TITLE_CHARS);
        assert!(title.ends_with(FORK_SUFFIX));
    }
}
