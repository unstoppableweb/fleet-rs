use std::time::Duration;

use fleet_core::{SessionId, TurnId, event::TurnInput};
use fleet_store::broker_delivery::{
    Acceptance, DispatchAttempt, DispatchOwner, DispatchTransport, DispatchUpdate, DispatchVerdict,
    EndDisposition, EndEvidence, EndOwner, InputConditions, InputOwner, InputTarget, ProviderFence,
    ProviderFenceUpdate, TransportProcess, TurnStamp, WaitingTurn, Write, cutover,
    dispatch_receipt_matches, owner_snapshot,
};
use fleet_store::{StoreError, WriteCmd};
use uuid::Uuid;

use super::{
    Actor, CallError, Dispatch, ExpireWait, Live, StartFailed, StartOutcome, TurnEndSource,
};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::OwnedEnd;

#[derive(Clone, Copy)]
pub(super) struct OwnedTurn {
    pub(super) confirm_start: bool,
    pub(super) key: InputOwner,
    pub(super) stamp: TurnStamp,
    attempt: Option<DispatchAttempt>,
    pub(super) submission_unknown: bool,
}

impl OwnedTurn {
    fn dispatch(
        self,
        session: SessionId,
        attempt: DispatchAttempt,
        update: DispatchUpdate,
    ) -> DispatchOwner {
        DispatchOwner {
            operation: Uuid::now_v7(),
            session,
            owner: self.key,
            turn: self.stamp,
            attempt,
            update,
        }
    }
}

fn writer_error(error: StoreError) -> ServiceError {
    match error {
        StoreError::Refused(reason) => ServiceError::conflict(reason),
        error => error.into(),
    }
}

fn unresolved(error: ServiceError) -> StartFailed {
    StartFailed {
        error: CallError::Rejected(error),
        outcome: StartOutcome::Ambiguous,
    }
}

fn dispatch_transport(live: &Live) -> Option<DispatchTransport> {
    if live.handle.executes_in_process() {
        Some(DispatchTransport::InProcess)
    } else {
        live.handle
            .os_pid()
            .and_then(|pid| live.bound_harness_process(pid))
            .map(|identity| {
                DispatchTransport::Process(TransportProcess {
                    pid: identity.pid,
                    start_time: identity.start_time,
                })
            })
    }
}

impl Actor {
    pub(super) async fn expire_wait(&mut self, command: ExpireWait) {
        let ExpireWait {
            proof,
            operation,
            confirming,
            committed,
            reply,
        } = command;
        let Some(proof) = proof else {
            self.release_wait_guard(false);
            let _ = reply.send(Ok(()));
            return;
        };
        if self
            .live
            .writer_life
            .map(|(incarnation, life)| (incarnation, Some(life)))
            != Some((proof.key.incarnation, proof.key.life))
        {
            let _ = reply.send(Err(ServiceError::conflict("background_wait_stale").into()));
            return;
        }
        let again = (self.env.hooks()).is_some_and(|hooks| hooks.check_begins_again(self.id));
        if !confirming && (again || self.provider_turn.is_some()) {
            let _ = reply.send(Err(ServiceError::conflict("background_wait_blocked").into()));
            return;
        }
        let expire = Write::EndOwner(Box::new(EndOwner {
            operation,
            session: self.id,
            owner: proof.key,
            turn: proof.turn,
            evidence: proof.evidence,
            disposition: EndDisposition::FailReleasedWait,
        }));
        if let Err(error) = self
            .env
            .store()
            .write(WriteCmd::BrokerDelivery(Box::new(expire)))
            .await
        {
            let error = match error {
                StoreError::Refused(_) => ServiceError::conflict("background_wait_stale"),
                other => other.into(),
            };
            let _ = reply.send(Err(error.into()));
            return;
        }
        #[cfg(test)]
        self.env.before_expiry_projection.pause(self.id).await;
        committed();
        self.release_wait_guard(true);
        #[cfg(test)]
        self.env.background_expiry_committed.pause(self.id).await;
        let _ = reply.send(Ok(()));
    }

    fn release_wait_guard(&mut self, committed: bool) {
        if self.turn.is_none()
            && (std::mem::take(&mut self.background_followup)
                || committed && !self.live.row.lock().background.is_empty())
            && self.background_grace.is_none()
        {
            self.arm_background_grace();
            let held = self.background_grace.is_some();
            self.live.background.store(held, super::Ordering::Release);
            if !held {
                self.env.admission.maybe_victim();
            }
        }
    }

    pub(super) async fn unused_reservation(&self) -> Option<InputOwner> {
        let installed = self.live.writer_life?;
        let session = self.id;
        let current = match self
            .env
            .store()
            .read(move |conn| owner_snapshot(conn, session))
            .await
        {
            Ok(current) => current?,
            Err(error) => {
                tracing::warn!(%session, %error, "could not read the unused reservation");
                return None;
            }
        };
        ((current.key.incarnation, current.key.life) == (installed.0, Some(installed.1))
            && current.phase == fleet_store::broker_delivery::OwnerPhase::Reserved
            && current.slot_held
            && current.turn.is_none())
        .then_some(current.key)
    }

    /// The store refuses an end when the owner changed between the read and the write: the run with
    /// the slot can end then. If the start of the turn was refused, more changes can come. So an
    /// end has five tries.
    pub(super) async fn write_provider_fence(&mut self, turn: TurnId, ended: bool) -> bool {
        for _ in 0..if ended { 5 } else { 1 } {
            if self.try_provider_fence(turn, ended).await {
                return true;
            }
        }
        if ended {
            tracing::error!(session = %self.id, %turn, "an ended turn is not stored: an open session stays busy");
        }
        false
    }

    async fn try_provider_fence(&mut self, turn: TurnId, ended: bool) -> bool {
        use fleet_store::broker_delivery::{OwnerPhase, WaitExpiryState, wait_expiry_state};

        if ended && self.provider_unfenced && self.provider_turn == Some(turn) {
            return true;
        }
        let Some((incarnation, life)) = self.live.writer_life else {
            return false;
        };
        let session = self.id;
        let store = self.env.store();
        let result = async {
            let (snapshot, unfenced) = store
                .read(move |conn| {
                    let snapshot = owner_snapshot(conn, session)?;
                    let unfenced = !ended
                        && snapshot.is_some_and(|owner| {
                            owner.phase == OwnerPhase::WaitExpiring
                                && !owner.reopening
                                && owner.provider_fence.is_none()
                        })
                        && matches!(wait_expiry_state(conn, session)?, WaitExpiryState::Marked)
                        && owner_snapshot(conn, session)? == snapshot;
                    Ok((snapshot, unfenced))
                })
                .await?;
            #[cfg(test)]
            crate::sessions::BEFORE_FENCE_WRITE.pause(session).await;
            let current =
                snapshot.ok_or_else(|| StoreError::Refused("turn_owner_missing".into()))?;
            if (current.key.incarnation, current.key.life) != (incarnation, Some(life)) {
                return Err(StoreError::Refused("actor_life_stale".into()));
            }
            if unfenced {
                self.provider_unfenced = true;
                return Ok(());
            }
            let update = if ended {
                ProviderFenceUpdate::End
            } else {
                ProviderFenceUpdate::Start(dispatch_transport(&self.live))
            };
            store
                .write(WriteCmd::BrokerDelivery(Box::new(Write::ProviderFence(
                    Box::new(ProviderFence {
                        operation: Uuid::now_v7(),
                        session,
                        owner: current.key,
                        turn,
                        update,
                    }),
                ))))
                .await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%session, %turn, ended, %error, "provider fence write did not commit");
            return false;
        }
        true
    }

    pub(super) fn owns_committed_turn(&self, turn: TurnId) -> bool {
        self.owned_turn
            .as_deref()
            .is_some_and(|owner| owner.stamp.turn == turn)
    }

    pub(super) async fn input_owner(
        &self,
        turn: TurnId,
        attempt: Option<crate::broker::ResumeAttempt>,
        superseding: Option<TurnStamp>,
    ) -> ServiceResult<Option<(OwnedTurn, Option<WaitingTurn>)>> {
        let delegate = self.live.row.lock().parent.is_some();
        let Some((incarnation, life)) = self.live.writer_life else {
            return if self
                .env
                .hooks()
                .is_some_and(|hooks| hooks.writer_owns_input())
            {
                Err(ServiceError::conflict("actor_life_missing").not_sent())
            } else {
                Ok(None)
            };
        };
        if self.owned_turn.is_some() && superseding.is_none() {
            return Err(
                ServiceError::conflict("receiver_busy: previous input has no exact end").not_sent(),
            );
        }
        let session = self.id;
        #[cfg(test)]
        if crate::sessions::FAIL_INPUT_OWNER_READ.take(session) {
            return Err(StoreError::Closed.into());
        }
        let snapshot = self
            .env
            .store()
            .read(move |conn| owner_snapshot(conn, session))
            .await?
            .ok_or_else(|| ServiceError::conflict("turn_owner_missing").not_sent())?;
        let key = snapshot.key;
        if (incarnation, Some(life)) != (key.incarnation, key.life) {
            return Err(ServiceError::conflict("actor_life_stale").not_sent());
        }
        if (attempt.is_some() || (delegate && key.reservation.is_some()))
            && attempt.map_or(
                self.installed_reservation.as_deref() != Some(&key),
                |attempt| !attempt.matches_input_owner(key),
            )
        {
            return Err(ServiceError::conflict("reservation_stale").not_sent());
        }
        let waiting = snapshot
            .turn
            .zip(snapshot.wait)
            .map(|(stamp, wait)| WaitingTurn { stamp, wait });
        Ok(key.life.map(|life| {
            (
                OwnedTurn {
                    confirm_start: key.reservation.is_some(),
                    key,
                    stamp: TurnStamp {
                        life,
                        turn,
                        revision: key.revision,
                    },
                    attempt: None,
                    submission_unknown: false,
                },
                waiting,
            )
        }))
    }

    pub(super) fn superseded_uncharged_turn(&self) -> Option<TurnStamp> {
        self.owned_turn
            .as_deref()
            .filter(|owner| owner.key.reservation.is_none() && owner.submission_unknown)
            .map(|owner| owner.stamp)
    }

    pub(super) fn take_charged_end(
        &mut self,
        turn: TurnId,
        source: TurnEndSource,
    ) -> Option<OwnedEnd> {
        let owner = self
            .owned_turn
            .as_deref()
            .copied()
            .filter(|owner| owner.key.reservation.is_some() && owner.stamp.turn == turn)?;
        let evidence = end_evidence(source, owner.attempt)?;
        self.owned_turn = None;
        Some(OwnedEnd {
            key: owner.key,
            turn: owner.stamp,
            evidence,
        })
    }

    pub(super) fn charged_turn(&self) -> Option<TurnId> {
        self.owned_turn
            .as_deref()
            .filter(|owner| owner.key.reservation.is_some())
            .map(|owner| owner.stamp.turn)
    }

    pub(super) async fn commit_owned_turn(
        &self,
        owner: OwnedTurn,
        input: &TurnInput,
        conditions: InputConditions,
        dispatch: &Dispatch,
        (retry_cancel, mail): (
            Option<tokio_util::sync::CancellationToken>,
            Option<&crate::broker::MailAttempt>,
        ),
    ) -> Result<(), StartFailed> {
        #[cfg(test)]
        self.env.before_owned_input_commit.pause(self.id).await;
        let cancel = match dispatch {
            Dispatch::Turn { cancel, .. } => cancel.clone(),
            Dispatch::Compact { .. } => None,
        };
        let shutdown = self.env.deps.shutdown.clone();
        let acceptance = Acceptance {
            parent: self.id,
            target: InputTarget {
                turn: owner.stamp.turn,
                steer: None,
            },
            input: input.clone(),
            reports: Vec::new(),
        };
        let operation = Uuid::now_v7();
        let writer_mail = mail.cloned();
        let verdict = cutover::commit_owned_input_with_fence(
            self.env.store(),
            operation,
            acceptance,
            owner.key,
            conditions,
            move |fence| {
                !shutdown.is_cancelled()
                    && cancel.as_ref().is_none_or(|token| !token.is_cancelled())
                    && retry_cancel
                        .as_ref()
                        .is_none_or(|token| !token.is_cancelled())
                    && match &writer_mail {
                        Some(mail) => mail.writer_admitted(operation, fence),
                        None => fence.claim(),
                    }
            },
            self.env.deps.shutdown.cancelled(),
        )
        .await;
        if let Some(mail) = mail {
            mail.observe(crate::broker::MailEvidence::WriterResult(
                operation,
                verdict.clone(),
            ));
        }
        match verdict {
            cutover::InputCommit::Committed => Ok(()),
            cutover::InputCommit::Refused(reason) => {
                Err(ServiceError::conflict(reason).not_sent().into())
            }
            cutover::InputCommit::Rejected
                if self.env.is_closing()
                    && matches!(
                        dispatch,
                        Dispatch::Turn {
                            scheduled: true,
                            ..
                        }
                    ) =>
            {
                Err(ServiceError::shutting_down().into())
            }
            cutover::InputCommit::Rejected => {
                Err(ServiceError::conflict("turn input was not accepted")
                    .not_sent()
                    .into())
            }
            cutover::InputCommit::Unresolved => Err(unresolved(ServiceError::unavailable(
                "input_verdict_unresolved",
            ))),
        }
    }

    pub(super) async fn claim_owned_submission(&mut self, turn: TurnId) -> Result<(), StartFailed> {
        let Some(current) = self
            .owned_turn
            .as_deref_mut()
            .filter(|owner| owner.stamp.turn == turn)
        else {
            return Ok(());
        };
        let attempt = match current.attempt {
            None => DispatchAttempt::First,
            Some(DispatchAttempt::First) => DispatchAttempt::Retry,
            Some(DispatchAttempt::Retry) => {
                return Err(unresolved(ServiceError::conflict(
                    "dispatch_attempt_exhausted",
                )));
            }
        };
        let update = dispatch_transport(&self.live)
            .map_or(DispatchUpdate::Submit, DispatchUpdate::SubmitWithTransport);
        let change = current.dispatch(self.id, attempt, update);
        let ack = self.env.store().write(dispatch_command(change)).await;
        #[cfg(test)]
        let ack = if ack.is_ok()
            && self
                .env
                .lose_submission_ack
                .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            Err(StoreError::Closed)
        } else {
            ack
        };
        let result = match ack {
            Ok(ack) if ack.rows == 1 => {
                current.attempt = Some(attempt);
                Ok(())
            }
            Ok(_) => Err(unresolved(ServiceError::conflict("dispatch_not_new"))),
            Err(StoreError::Refused(reason)) if reason == "provider_turn_busy" => {
                Err(ServiceError::conflict(reason).not_sent().into())
            }
            Err(StoreError::Closed) => match reconcile_unsent_submission(&self.env, change).await {
                Ok(settled) => {
                    if settled {
                        current.attempt = Some(attempt);
                    }
                    Err(ServiceError::unavailable("dispatch_acknowledgement_lost")
                        .not_sent()
                        .into())
                }
                Err(error) => Err(error),
            },
            Err(error) => Err(unresolved(writer_error(error))),
        };
        result.map_err(|mut failed| {
            if attempt == DispatchAttempt::First
                && let CallError::Rejected(error) = &mut failed.error
            {
                error.not_sent = true;
            }
            failed
        })
    }

    pub(super) async fn record_owned_dispatch(
        &mut self,
        turn: TurnId,
        verdict: DispatchVerdict,
    ) -> Result<(), StartFailed> {
        let Some((owner, attempt)) = self
            .owned_turn
            .as_deref_mut()
            .filter(|owner| owner.stamp.turn == turn)
            .and_then(|owner| {
                let attempt = owner.attempt?;
                Some((owner, attempt))
            })
        else {
            return Ok(());
        };
        let change = owner.dispatch(self.id, attempt, DispatchUpdate::Resolve(verdict));
        self.env
            .store()
            .write(dispatch_command(change))
            .await
            .map_err(|error| unresolved(writer_error(error)))?;
        if verdict == DispatchVerdict::RetireUnchargedUnknown {
            self.owned_turn = None;
        } else if verdict == DispatchVerdict::Unknown {
            owner.submission_unknown = true;
        }
        Ok(())
    }

    pub(super) async fn finish_uncharged_exit(&mut self) -> Option<TurnId> {
        if let Some(owner) = self
            .owned_turn
            .as_deref()
            .copied()
            .filter(|owner| owner.key.reservation.is_none())
            && self
                .finish_owned_turn(owner.stamp.turn, TurnEndSource::Provider)
                .await
        {
            return Some(owner.stamp.turn);
        }
        None
    }

    pub(super) async fn finish_owned_turn(&mut self, turn: TurnId, source: TurnEndSource) -> bool {
        let Some(owner) = self
            .owned_turn
            .as_deref()
            .filter(|owner| owner.stamp.turn == turn)
        else {
            return false;
        };
        let Some(evidence) = end_evidence(source, owner.attempt) else {
            return false;
        };
        let command = Write::EndOwner(Box::new(EndOwner {
            operation: Uuid::now_v7(),
            session: self.id,
            owner: owner.key,
            turn: owner.stamp,
            evidence,
            disposition: EndDisposition::Idle,
        }));
        let handoff_refusal = source == TurnEndSource::DefinitelyUnsent
            && self
                .handoff_run
                .as_ref()
                .is_some_and(|run| run.due_turn == Some(turn) && run.echo.is_some());
        for _ in 0..if handoff_refusal { 2 } else { 1 } {
            if handoff_refusal && self.settle_fault() {
                continue;
            }
            if let Err(error) = self
                .env
                .store()
                .write(WriteCmd::BrokerDelivery(Box::new(command.clone())))
                .await
            {
                tracing::warn!(session = %self.id, %turn, %error, "could not settle exact turn owner");
                continue;
            }
            self.owned_turn = None;
            if handoff_refusal && let Some(run) = self.handoff_run.as_mut() {
                let echo = run.echo.take();
                run.display = None;
                run.due_turn = None;
                if let Some(state) = self
                    .live
                    .row
                    .lock()
                    .handoff
                    .as_mut()
                    .filter(|state| state.due_sent == echo)
                {
                    state.due_sent = None;
                }
            }
            return true;
        }
        false
    }
}

fn dispatch_command(change: DispatchOwner) -> WriteCmd {
    WriteCmd::BrokerDelivery(Box::new(Write::DispatchOwner(Box::new(change))))
}

async fn reconcile_unsent_submission(
    env: &super::Env,
    change: DispatchOwner,
) -> Result<bool, StartFailed> {
    const STEP: Duration = Duration::from_secs(5);
    let cancelled = || unresolved(ServiceError::unavailable("dispatch_verdict_unresolved"));
    let store = env.store();
    let shutdown = &env.deps.shutdown;
    let mut delay = Duration::from_millis(50);
    loop {
        let receipt = store.read(move |conn| dispatch_receipt_matches(conn, change));
        tokio::select! {
            () = shutdown.cancelled() => return Err(cancelled()),
            result = tokio::time::timeout(STEP, receipt) => match result {
                Ok(Ok(Some(true))) => break,
                Ok(Ok(Some(false))) => return Err(unresolved(ServiceError::conflict("operation_mismatch"))),
                Ok(Ok(None)) => return Ok(false),
                _ => {}
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => return Err(cancelled()),
            () = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(2));
    }
    let refusal = DispatchOwner {
        operation: Uuid::now_v7(),
        update: DispatchUpdate::Resolve(DispatchVerdict::DefinitelyRefused),
        ..change
    };
    let mut delay = Duration::from_millis(50);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Err(cancelled()),
            result = tokio::time::timeout(STEP, store.write(dispatch_command(refusal))) => match result {
                Ok(Ok(_)) => return Ok(true),
                Ok(Err(error @ StoreError::Refused(_))) => return Err(unresolved(writer_error(error))),
                _ => {}
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => return Err(cancelled()),
            () = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

fn end_evidence(source: TurnEndSource, attempt: Option<DispatchAttempt>) -> Option<EndEvidence> {
    match (source, attempt) {
        (TurnEndSource::Provider, Some(attempt)) => Some(EndEvidence::Confirmed(attempt)),
        (TurnEndSource::DefinitelyUnsent, attempt) => Some(EndEvidence::DefinitelyUnsent(attempt)),
        _ => None,
    }
}
