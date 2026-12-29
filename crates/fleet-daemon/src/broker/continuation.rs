use std::sync::{Arc, Weak};
use std::time::Duration;

use fleet_core::SessionId;
use fleet_store::broker_delivery::{
    EndEvidence, InputOwner, OwnerPhase, OwnerSnapshot, PersonWake, ReopenOwner, ReopenUpdate,
    WaitingTurn, WakeReservation, Write, owner_snapshot,
};
use fleet_store::{Store, StoreError, WriteCmd};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::state::{Continuation, WakeUndo};
use super::{Inner, ResumeAttempt};
use crate::error::{EarlierTurn, ServiceError, ServiceResult, UnsentCause};

const WAKE_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Returns this wait and doubles the next one, up to two seconds.
fn next_wake_wait(delay: &mut Duration) -> Duration {
    let wait = *delay;
    *delay = (wait * 2).min(Duration::from_secs(2));
    wait
}

/// Logs the first failed restore, then only at each power of two.
fn warn_wake_retry(session: SessionId, failures: &mut u32, error: &StoreError) {
    *failures = failures.saturating_add(1);
    if failures.is_power_of_two() {
        tracing::warn!(%session, %error, failures, "delegate wait not restored yet; trying again");
    }
}

/// A committed reopen Begin. Cleanup can only clear this exact marker.
#[derive(Debug)]
pub struct WriterReopen {
    store: Store,
    shutdown: CancellationToken,
    retry_broker: Weak<Inner>,
    session: SessionId,
    begun: OwnerSnapshot,
    pending: bool,
}

impl WriterReopen {
    pub(crate) fn finish_row(&self) -> WriteCmd {
        reopen_command(self.session, self.begun, ReopenUpdate::FinishRow)
    }

    pub(crate) fn finished(&mut self) {
        self.pending = false;
        retry_reopened(&self.retry_broker, self.session, self.begun.wait);
    }

    pub(crate) async fn abort(&mut self) {
        if self.pending && abort_reopen(&self.store, self.session, self.begun).await {
            self.finished();
        }
    }
}

impl Drop for WriterReopen {
    fn drop(&mut self) {
        if !self.pending {
            return;
        }
        let store = self.store.clone();
        let shutdown = self.shutdown.clone();
        let retry_broker = self.retry_broker.clone();
        let (session, begun) = (self.session, self.begun);
        tokio::spawn(async move {
            let mut delay = Duration::from_millis(50);
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    finished = abort_reopen(&store, session, begun) => {
                        if finished {
                            retry_reopened(&retry_broker, session, begun.wait);
                            return;
                        }
                    }
                }
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(Duration::from_secs(2));
            }
        });
    }
}

fn retry_reopened(broker: &Weak<Inner>, session: SessionId, wait: Option<Uuid>) {
    let Some(inner) = broker.upgrade() else {
        return;
    };
    inner.recheck_hour(session);
    let mut state = inner.state.lock();
    let Some(run) = state.runs.get_mut(&session) else {
        return;
    };
    let Some(retry) = run
        .retry_wait
        .as_mut()
        .filter(|retry| Some(retry.id) == wait)
    else {
        return;
    };
    retry.reopening = false;
    if retry.cancel.is_cancelled() {
        inner.reconcile_retry(session);
    }
    let root = run.rec.root;
    let launched = inner.pump(&mut state, root, inner.limits().tree_concurrency_cap());
    inner.publish_waits(&mut state);
    drop(state);
    inner.launch(launched);
}

#[cfg(test)]
pub(super) static BEFORE_REOPEN_ABORT: std::sync::LazyLock<crate::test_gate::Gate> =
    std::sync::LazyLock::new(crate::test_gate::Gate::default);

async fn abort_reopen(store: &Store, session: SessionId, begun: OwnerSnapshot) -> bool {
    #[cfg(test)]
    BEFORE_REOPEN_ABORT.pause(session).await;
    matches!(
        store
            .write(reopen_command(session, begun, ReopenUpdate::Abort))
            .await,
        Ok(_) | Err(StoreError::Refused(_))
    )
}

fn reopen_command(session: SessionId, expected: OwnerSnapshot, update: ReopenUpdate) -> WriteCmd {
    WriteCmd::BrokerDelivery(Box::new(Write::ReopenOwner(Box::new(ReopenOwner {
        operation: Uuid::now_v7(),
        session,
        expected,
        update,
    }))))
}

impl Inner {
    pub(super) async fn begin_reopened_owner(
        self: &Arc<Self>,
        session: SessionId,
        expected: OwnerSnapshot,
    ) -> ServiceResult<WriterReopen> {
        let revision = next_revision(expected.key)?;
        let mirrored_revision = u64::try_from(revision).map_err(|_| stale())?;
        let begun = OwnerSnapshot {
            key: InputOwner {
                revision,
                ..expected.key
            },
            reopening: true,
            ..expected
        };
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let retry_broker = Arc::downgrade(&inner);
            {
                let mut state = inner.state.lock();
                if expected.phase == OwnerPhase::Waiting
                    && let Some(run) = state.runs.get_mut(&session)
                    && let Some(retry) = run
                        .retry_wait
                        .as_mut()
                        .filter(|retry| Some(retry.id) == expected.wait)
                {
                    if run.settling || retry.reopening || run.reservation.is_some() {
                        return Err(stale());
                    }
                    retry.reopening = true;
                }
            }
            if let Err(error) = inner
                .deps
                .store
                .write(reopen_command(session, expected, ReopenUpdate::Begin))
                .await
            {
                retry_reopened(&retry_broker, session, begun.wait);
                let mut error = continuation_error(error);
                if error.message == "receiver_busy" {
                    let turn = earlier_turn(expected);
                    error.message = crate::sessions::earlier_turn_message(turn);
                    error = error.unsent(UnsentCause::EarlierTurn(turn));
                }
                return Err(error);
            }
            if let Some(run) = inner.state.lock().runs.get_mut(&session) {
                let open = matches!(run.timed_wait(), Some(super::state::WaitView::Open(_)));
                run.reopen_revision = mirrored_revision;
                if let Some(end) = run.owned_wait.as_mut() {
                    let same_wait = expected.phase == OwnerPhase::Waiting
                        && Some(end.turn) == expected.turn
                        && expected.wait.map(EndEvidence::Waiting) == Some(end.evidence);
                    if end.key == expected.key {
                        end.key = begun.key;
                        if open
                            && same_wait
                            && let Some(wait) = &mut run.background_wait
                        {
                            wait.proof = Some(*end);
                        }
                    } else if same_wait
                        && let Some(undo) = &mut run.wake_undo
                        && undo
                            .reopened
                            .as_ref()
                            .is_none_or(|key| key.revision < revision)
                    {
                        let reopened = InputOwner {
                            life: begun.key.life,
                            revision,
                            ..end.key
                        };
                        if reopened == begun.key {
                            undo.reopened = Some(Box::new(reopened));
                        }
                    }
                }
            }
            Ok(WriterReopen {
                store: inner.deps.store.clone(),
                shutdown: inner.deps.shutdown.clone(),
                retry_broker,
                session,
                begun,
                pending: true,
            })
        })
        .await
        .map_err(|_| ServiceError::unavailable("the reopen writer task stopped"))?
    }

    pub(super) async fn install_reopened_owner(
        &self,
        session: SessionId,
        mut fence: WriterReopen,
    ) -> ServiceResult<Option<InputOwner>> {
        if session != fence.session {
            return Err(stale());
        }
        let begun = fence.begun;
        let write = reopen_command(session, begun, ReopenUpdate::InstallLife);
        if let Err(error) = self.deps.store.write(write).await {
            fence.abort().await;
            return Err(continuation_error(error));
        }
        let key = InputOwner {
            life: Some(begun.key.revision),
            ..begun.key
        };
        if begun.phase == OwnerPhase::Waiting
            && let Some(run) = self.state.lock().runs.get_mut(&session)
        {
            if let Some(end) = run.owned_wait.as_mut()
                && end.key == begun.key
            {
                end.key = key;
            }
            if let Some(undo) = &mut run.wake_undo
                && let Some(reopened) = undo.reopened.as_deref_mut()
                && *reopened == begun.key
            {
                *reopened = key;
            }
        }
        fence.finished();
        Ok(Some(key))
    }

    pub(super) async fn claim_continuation(
        &self,
        attempt: ResumeAttempt,
        source: Option<Continuation<'_>>,
    ) -> ServiceResult<Option<WakeReservation>> {
        self.claim_wake(attempt, source, None).await
    }

    pub(super) async fn claim_wake(
        &self,
        attempt: ResumeAttempt,
        source: Option<Continuation<'_>>,
        person: Option<PersonWake>,
    ) -> ServiceResult<Option<WakeReservation>> {
        let child = attempt.key.child;
        let operation = Uuid::now_v7();
        let (proof, end) = {
            let mut state = self.state.lock();
            let run = state
                .runs
                .get_mut(&child)
                .filter(|run| attempt.can_send(run) && run.admits(source))
                .ok_or_else(stale)?;
            let grant = run.reservation.as_ref().ok_or_else(stale)?;
            run.wake_operation = Some(operation);
            (grant.proof(), run.owned_wait)
        };
        let Some(end) = end else {
            return Ok(None);
        };
        let EndEvidence::Waiting(wait) = end.evidence else {
            return Err(stale());
        };
        let wake = WakeReservation {
            operation,
            receiver: child,
            predecessor: end.key,
            waiting: WaitingTurn {
                stamp: end.turn,
                wait,
            },
            reservation: attempt.reservation,
        };
        self.write_continuation(Write::ClaimWake {
            wake,
            proof,
            person,
        })
        .await
        .map_err(continuation_error)?;
        Ok(Some(wake))
    }

    pub(super) async fn restore_continuation(
        self: &Arc<Self>,
        wake: &WakeReservation,
        mut blocked: Option<oneshot::Sender<()>>,
    ) -> ServiceResult<()> {
        let session = wake.receiver;
        let reserved = InputOwner {
            reservation: Some(wake.reservation),
            ..wake.predecessor
        };
        let (notify, mut retry) = mpsc::channel(1);
        let _guard = RestoreGuard {
            inner: self,
            session,
            notify: notify.downgrade(),
        };
        {
            let mut state = self.state.lock();
            let run = state
                .runs
                .get_mut(&session)
                .filter(|run| run.matches_owner(reserved) && run.wake_undo.is_none())
                .ok_or_else(stale)?;
            run.wake_undo = Some(WakeUndo {
                notify,
                reopened: None,
                settlement: None,
            });
        }
        let operation = Uuid::now_v7();
        let mut delay = WAKE_RETRY_DELAY;
        let mut failures = 0;
        let (owner, revision) = 'probe: loop {
            if retry.is_closed() || self.closing() {
                return Err(stale());
            }
            #[cfg(test)]
            self.gates.wake_probing.pause(session).await;
            #[cfg(test)]
            self.gates.wake_reading.signal(session);
            let snapshot = tokio::select! {
                biased;
                () = self.deps.shutdown.cancelled() => return Err(stale()),
                result = self.deps.store.read(move |conn| owner_snapshot(conn, session)) => result,
            };
            let current = match snapshot {
                Ok(Some(current)) => current,
                Ok(None) => return Err(stale()),
                Err(error) => {
                    warn_wake_retry(session, &mut failures, &error);
                    self.retry_wake(&mut delay, blocked.take()).await?;
                    continue;
                }
            };
            let owner = InputOwner {
                life: current.key.life,
                revision: current.key.revision,
                ..reserved
            };
            if current.key != owner
                || current.turn != Some(wake.waiting.stamp)
                || current.wait != Some(wake.waiting.wait)
                || (current.phase, current.slot_held) != (OwnerPhase::Reserved, true)
                || current.dispatch_attempt.is_some()
            {
                return Err(stale());
            }
            if current.reopening {
                self.retry_wake(&mut delay, blocked.take()).await?;
                continue;
            }
            let revision = next_revision(owner)?;
            if current.provider_fence.is_none() {
                loop {
                    let undo = Write::UndoWake {
                        operation,
                        wake: *wake,
                        owner,
                    };
                    match self.write_continuation(undo).await {
                        Ok(()) => break 'probe (owner, revision),
                        Err(StoreError::Refused(reason)) => match reason.as_str() {
                            "receiver_busy"
                            | "reopen_in_progress"
                            | "reopen_revision_changed"
                            | "turn_owner_mismatch" => {
                                let error = StoreError::Refused(reason);
                                warn_wake_retry(session, &mut failures, &error);
                                self.retry_wake(&mut delay, blocked.take()).await?;
                                continue 'probe;
                            }
                            _ => return Err(ServiceError::conflict(reason).not_sent()),
                        },
                        Err(_) if retry.is_closed() => return Err(stale()),
                        Err(error) => {
                            warn_wake_retry(session, &mut failures, &error);
                            self.retry_wake(&mut delay, blocked.take()).await?;
                        }
                    }
                }
            }
            if let Some(blocked) = blocked.take() {
                let _ = blocked.send(());
            }
            #[cfg(all(test, feature = "test-support"))]
            self.gates.wake_blocked.pause_bounded(session).await;
            let notice = retry.recv();
            #[cfg(test)]
            let mut pending = std::pin::pin!(notice);
            #[cfg(test)]
            let notice = std::future::poll_fn(|cx| {
                let result = pending.as_mut().poll(cx);
                self.gates.wake_waiting.signal(session);
                result
            });
            tokio::select! {
                () = self.deps.shutdown.cancelled() => return Err(stale()),
                notice = notice => if notice.is_none() { return Err(stale()); },
                // A turn that ends while its session closes sends no notice.
                () = tokio::time::sleep(next_wake_wait(&mut delay)) => {}
            }
        };
        #[cfg(all(test, feature = "test-support"))]
        self.gates.wake_restored.pause_bounded(session).await;
        let mut state = self.state.lock();
        let mut check = None;
        let mut settlement = None;
        if let Some(run) = state.runs.get_mut(&session)
            && run.matches_owner(owner)
            && let Some(end) = run.owned_wait.as_mut()
            && end.key == wake.predecessor
            && end.turn == wake.waiting.stamp
            && end.evidence == EndEvidence::Waiting(wake.waiting.wait)
        {
            let previous = *end;
            let restored = InputOwner {
                reservation: wake.predecessor.reservation,
                revision,
                ..owner
            };
            let undo = run.wake_undo.take().ok_or_else(stale)?;
            end.key = undo
                .reopened
                .filter(|key| key.revision > revision)
                .map_or(restored, |key| *key);
            if let Some(retry) = &run.settlement_retry {
                retry.notify_one();
            }
            if let Some(outcome) = undo.settlement {
                run.settlement_pending = false;
                settlement = Some((outcome, *end));
            }
            if let Some(retry) = run
                .retry_wait
                .as_ref()
                .filter(|retry| retry.id == wake.waiting.wait)
            {
                retry.cancel.cancel();
            }
            if let Some(wait) = run.background_wait.as_mut()
                && wait.epoch == run.background_epoch
                && wait.proof == Some(previous)
            {
                wait.proof = Some(*end);
                let (old_grant, new_grant) = ((previous, wait.epoch), (*end, wait.epoch));
                check = wait.notify_expiry();
                if let Some(grant) = state.idle_wait_grants.get_mut(&session)
                    && *grant == old_grant
                {
                    *grant = new_grant;
                }
            }
        }
        if let Some((outcome, proof)) = settlement {
            self.begin_durable_settlement_with(&mut state, session, *outcome, Some(proof));
        }
        drop(state);
        if let Some((proof, epoch)) = check {
            self.spawn_due(session, epoch, Some(proof));
        }
        Ok(())
    }

    async fn retry_wake(
        &self,
        delay: &mut Duration,
        blocked: Option<oneshot::Sender<()>>,
    ) -> ServiceResult<()> {
        if let Some(blocked) = blocked {
            let _ = blocked.send(());
        }
        let wait = next_wake_wait(delay);
        tokio::select! {
            () = self.deps.shutdown.cancelled() => Err(ServiceError::unavailable("the delegation broker is closing")),
            () = tokio::time::sleep(wait) => Ok(()),
        }
    }

    async fn write_continuation(&self, command: Write) -> fleet_store::Result<()> {
        #[cfg(test)]
        if let Write::UndoWake { wake, .. } = &command {
            self.gates.before_wake_undo.pause(wake.receiver).await;
            if self.gates.wake_undo_lost.take(wake.receiver) {
                self.deps
                    .store
                    .write(WriteCmd::BrokerDelivery(Box::new(command)))
                    .await?;
                return Err(StoreError::Closed);
            }
        }
        #[cfg(all(test, feature = "test-support"))]
        if let Write::UndoWake { wake, .. } = &command
            && self.gates.wake_undo_unknown.take(wake.receiver)
        {
            self.gates
                .wake_undo_reply
                .pause_bounded(wake.receiver)
                .await;
            return Err(StoreError::Closed);
        }
        self.deps
            .store
            .write(WriteCmd::BrokerDelivery(Box::new(command)))
            .await
            .map(|_| ())
    }
}

struct RestoreGuard<'a> {
    inner: &'a Arc<Inner>,
    session: SessionId,
    notify: mpsc::WeakSender<()>,
}

impl Drop for RestoreGuard<'_> {
    fn drop(&mut self) {
        let Some(notify) = self.notify.upgrade() else {
            return;
        };
        let mut state = self.inner.state.lock();
        if let Some(run) = state.runs.get_mut(&self.session)
            && let Some(undo) = run
                .wake_undo
                .take_if(|undo| undo.notify.same_channel(&notify))
            && let Some(outcome) = undo.settlement
        {
            run.settlement_pending = false;
            let proof = run.owned_wait;
            self.inner
                .begin_durable_settlement_with(&mut state, self.session, *outcome, proof);
        }
    }
}

fn continuation_error(error: StoreError) -> ServiceError {
    match error {
        StoreError::Refused(reason) => ServiceError::conflict(reason).not_sent(),
        error @ (StoreError::Constraint(_)
        | StoreError::CommitFailed(_)
        | StoreError::DiskFull(_)) => ServiceError::from(error).not_sent(),
        error => error.into(),
    }
}

fn earlier_turn(owner: OwnerSnapshot) -> EarlierTurn {
    if owner.has_dispatch_fence() && owner.phase != OwnerPhase::Running {
        EarlierTurn::Delivery
    } else if owner.has_execution_fence() {
        EarlierTurn::End
    } else if owner.phase == OwnerPhase::InputCommitted {
        EarlierTurn::NotSubmitted
    } else {
        EarlierTurn::Settling
    }
}

fn stale() -> ServiceError {
    ServiceError::conflict("reservation_stale").not_sent()
}

fn next_revision(key: InputOwner) -> ServiceResult<i64> {
    key.revision
        .checked_add(1)
        .ok_or_else(|| ServiceError::conflict("owner_epoch_exhausted").not_sent())
}
