use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::{SessionId, TurnId};
use fleet_protocol::request::{SendOptions, SendTurnIfBusy, TurnInput};
use fleet_store::broker_delivery::{EndEvidence, GenerationId};
use fleet_store::slot_reservation::SlotReservationProof;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use super::state::{Caps, Job, State};
use super::{Broker, FollowupDispatch, Inner, ResumeAttempt};
use crate::ctx::{OpenOrigin, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::Activity;

const MAX_PERSON_SEND_RECEIPTS: usize = 4096;
const PERSON_SEND_REPLAY_WINDOW: Duration = Duration::from_mins(10);

pub(crate) enum PersonSendResponse {
    Started(TurnId),
    Queued { turn: TurnId, queue_position: u32 },
}

pub(super) struct PersonSendReceipt {
    turn: TurnId,
    fingerprint: [u8; 32],
    verdict: watch::Sender<Option<(Instant, ServiceResult<TurnId>)>>,
}

impl PersonSendReceipt {
    fn queue_position(&self, child: SessionId, state: &super::state::State) -> Option<u32> {
        let root = state.runs.get(&child)?.rec.root;
        let position =
            state.trees.get(&root)?.queue.iter().position(
                |job| matches!(job, Job::Person(send) if send.receipt.turn == self.turn),
            )?;
        u32::try_from(position + 1).ok()
    }

    fn remember(&self, verdict: ServiceResult<TurnId>) {
        self.verdict.send_replace(Some((Instant::now(), verdict)));
    }

    fn expired(&self, now: Instant) -> bool {
        self.verdict
            .borrow()
            .as_ref()
            .is_some_and(|(finished, _)| now.duration_since(*finished) >= PERSON_SEND_REPLAY_WINDOW)
    }

    async fn wait(&self, ctx: &RequestCtx, inner: &Inner) -> ServiceResult<TurnId> {
        let mut verdict = self.verdict.subscribe();
        tokio::select! {
            verdict = verdict.wait_for(Option::is_some) => {
                verdict.ok().and_then(|recorded| recorded.as_ref().map(|(_, verdict)| verdict.clone()))
                    .unwrap_or_else(|| Err(ServiceError::unavailable("the send verdict is unknown")))
            }
            () = ctx.cancel.cancelled() => Err(ServiceError::unavailable("the caller disconnected; the send was not cancelled")),
            () = inner.deps.shutdown.cancelled() => Err(ServiceError::unavailable("the daemon is shutting down")),
        }
    }
}

pub(crate) struct PersonSend {
    pub(super) generation: GenerationId,
    pub(super) bytes: usize,
    input: TurnInput,
    _uploads: Option<fleet_core::file_lock::FileLock<Arc<std::fs::File>>>,
    options: SendOptions,
    origin: OpenOrigin,
    receipt: Arc<PersonSendReceipt>,
}

impl PersonSend {
    pub(super) fn refused(self, reason: &'static str) {
        self.receipt
            .remember(Err(ServiceError::conflict(reason).not_sent()));
    }
}

impl Broker {
    pub(crate) async fn send_waiting_continuation(
        &self,
        ctx: &RequestCtx,
        child: SessionId,
        input: &TurnInput,
        options: &SendOptions,
        if_busy: SendTurnIfBusy,
    ) -> ServiceResult<Option<PersonSendResponse>> {
        if self.inner.delivery.get().is_none() || !ctx.caller.is_person() {
            return Ok(None);
        }
        let key = ctx.meta.idempotency_key.as_ref().or_else(|| {
            if !ctx.allows_hold() {
                return None;
            }
            ctx.meta.delegate_fallback_key.as_ref().filter(|key| {
                !key.is_empty() && key.len() <= fleet_protocol::request::MAX_IDEMPOTENCY_KEY_LEN
            })
        });
        if let Some(key) = key {
            self.send_keyed_continuation(ctx, child, input, options, if_busy, key)
                .await
        } else {
            self.send_unkeyed_continuation(ctx, child, input, options, if_busy)
                .await
                .map(|turn| turn.map(PersonSendResponse::Started))
        }
    }

    async fn send_keyed_continuation(
        &self,
        ctx: &RequestCtx,
        child: SessionId,
        input: &TurnInput,
        options: &SendOptions,
        if_busy: SendTurnIfBusy,
        key: &CompactString,
    ) -> ServiceResult<Option<PersonSendResponse>> {
        let inner = &self.inner;
        let key = (child, key.clone());
        let idle = inner.sessions.activity(child) == Activity::Free;
        let probe = {
            let state = inner.state.lock();
            let receipt = state.person_receipts.get(&key).cloned();
            if receipt.is_none() && (!idle || waiting(&state, child).is_none()) {
                return Ok(None);
            }
            receipt.map(|receipt| {
                let position = ctx
                    .queued_turn_replies
                    .then(|| receipt.queue_position(child, &state))
                    .flatten();
                (receipt, position)
            })
        };
        if probe.is_none() && !inner.person_receiver_reachable(child).await? {
            return Ok(None);
        }
        let encoded = serde_json::to_vec(&(input, options)).map_err(|_| {
            ServiceError::invalid("the send input cannot be compared with an earlier request")
        })?;
        let bytes = encoded.len();
        let fingerprint = Sha256::digest(encoded).into();
        let (receipt, position) = if let Some(probe) = probe {
            probe
        } else {
            let store = inner.sessions.attachment_store();
            let files = Some(input.attachments.clone());
            let uploads = store.staged_uploads(child, files).await?;
            let (receipt, launched, position) = {
                let mut state = inner.state.lock();
                let (receipt, launched) =
                    if let Some(receipt) = state.person_receipts.get(&key).cloned() {
                        (receipt, Vec::new())
                    } else {
                        let Some(record) = waiting(&state, child) else {
                            return Err(ServiceError::conflict("reservation_stale").not_sent());
                        };
                        let root = record.root;
                        let generation = GenerationId::from(record);
                        let limits = inner.limits();
                        let cap = limits.tree_concurrency_cap();
                        if if_busy == SendTurnIfBusy::Reject
                            && needs_slot_queue(&state, root, child, cap)
                        {
                            return Err(slot_busy(if_busy));
                        }
                        let caps = Caps::of(&limits);
                        let retry = state.queued_retry(root, child);
                        if state.queue_full(root, caps.queue, retry.is_some())
                            || !state.bytes_fit_replacing(
                                bytes,
                                caps.budget,
                                retry.map_or(0, |(_, bytes)| bytes),
                            )
                        {
                            return Err(
                                ServiceError::exhausted("the send queue is full", 100).not_sent()
                            );
                        }
                        if state.person_receipts.len() >= MAX_PERSON_SEND_RECEIPTS {
                            let now = Instant::now();
                            state
                                .person_receipts
                                .retain(|_, receipt| !receipt.expired(now));
                            if state.person_receipts.len() >= MAX_PERSON_SEND_RECEIPTS {
                                return Err(ServiceError::exhausted(
                                    "the send retry ledger is full",
                                    100,
                                )
                                .not_sent());
                            }
                        }
                        options.validate().map_err(ServiceError::invalid)?;
                        let issuer = inner.reservation_issuer.read();
                        let issuer = issuer.as_ref().ok_or_else(|| {
                            ServiceError::unavailable("the delegation broker is closing").not_sent()
                        })?;
                        if let Some((wait, _)) = retry {
                            state.remove_retry(root, child, wait);
                        }
                        let receipt = Arc::new(PersonSendReceipt {
                            turn: TurnId::new(),
                            fingerprint,
                            verdict: watch::channel(None).0,
                        });
                        state.person_receipts.insert(key, Arc::clone(&receipt));
                        state.push_job(
                            root,
                            Job::Person(Box::new(PersonSend {
                                generation,
                                bytes,
                                input: input.clone(),
                                _uploads: uploads,
                                options: options.clone(),
                                origin: ctx.caller.open_origin(),
                                receipt: Arc::clone(&receipt),
                            })),
                            false,
                        );
                        let launched = state.pump(root, cap, issuer);
                        inner.publish_waits(&mut state);
                        (receipt, launched)
                    };
                let position = ctx
                    .queued_turn_replies
                    .then(|| receipt.queue_position(child, &state))
                    .flatten();
                (receipt, launched, position)
            };
            inner.launch(launched);
            (receipt, position)
        };
        if receipt.fingerprint != fingerprint {
            return Err(ServiceError::conflict(
                "operation_mismatch: this key names a different send",
            )
            .not_sent());
        }
        if let Some(queue_position) = position {
            return Ok(Some(PersonSendResponse::Queued {
                turn: receipt.turn,
                queue_position,
            }));
        }
        receipt
            .wait(ctx, inner)
            .await
            .map(|turn| Some(PersonSendResponse::Started(turn)))
    }

    async fn send_unkeyed_continuation(
        &self,
        ctx: &RequestCtx,
        child: SessionId,
        input: &TurnInput,
        options: &SendOptions,
        if_busy: SendTurnIfBusy,
    ) -> ServiceResult<Option<TurnId>> {
        let inner = &self.inner;
        if inner.sessions.activity(child) != Activity::Free
            || waiting(&inner.state.lock(), child).is_none()
        {
            return Ok(None);
        }
        if !inner.person_receiver_reachable(child).await? {
            return Ok(None);
        }
        options.validate().map_err(ServiceError::invalid)?;
        let attempt = {
            let mut state = inner.state.lock();
            let Some(record) = waiting(&state, child) else {
                return Ok(None);
            };
            let root = record.root;
            if needs_slot_queue(&state, root, child, inner.limits().tree_concurrency_cap()) {
                return Err(slot_busy(if_busy));
            }
            let issuer = inner.reservation_issuer.read();
            let issuer = issuer
                .as_ref()
                .ok_or_else(|| ServiceError::unavailable("the delegation broker is closing"))?;
            let Some(run) = state.runs.get_mut(&child) else {
                return Ok(None);
            };
            let reservation = run.reserve_slot(issuer).id();
            let attempt = ResumeAttempt {
                key: (&run.rec).into(),
                reservation,
            };
            state.trees.entry(root).or_default().running += 1;
            attempt
        };
        Arc::clone(inner)
            .send_person(
                (ctx, ctx.caller.open_origin()),
                attempt,
                TurnId::new(),
                input.clone(),
                options,
            )
            .await
            .map(Some)
    }
}

fn needs_slot_queue(state: &State, root: SessionId, child: SessionId, cap: u32) -> bool {
    state.runs[&child].reservation.is_some()
        || state
            .trees
            .get(&root)
            .is_some_and(|tree| tree.running >= cap || !tree.queue.is_empty())
}

fn slot_busy(if_busy: SendTurnIfBusy) -> ServiceError {
    let message = match if_busy {
        SendTurnIfBusy::Queue => {
            "receiver_busy: no delegate slot is available; update your client to queue sends"
        }
        SendTurnIfBusy::Reject => "receiver_busy: no delegate slot is available",
    };
    ServiceError::exhausted(message, 100).not_sent()
}

fn waiting(state: &State, child: SessionId) -> Option<&fleet_core::model::Delegation> {
    state
        .runs
        .get(&child)
        .filter(|run| {
            run.wait_completion.is_some()
                && !run.settlement_pending
                && !run.settling
                && run.pending_end.is_none()
                && !state.intents.contains_key(&child)
        })
        .map(|run| &run.rec)
}

pub(super) fn matches_generation(run: &super::state::Run, send: &PersonSend) -> bool {
    GenerationId::from(&run.rec) == send.generation
}

impl Inner {
    async fn person_receiver_reachable(&self, child: SessionId) -> ServiceResult<bool> {
        crate::sessions::check_wait_expiry(&self.deps.store, child).await?;
        Ok(self.sessions.is_live(child)
            || self.sessions.get(child).await?.state == fleet_core::model::SessionState::Parked)
    }

    pub(super) async fn run_person_send(
        self: Arc<Self>,
        send: PersonSend,
        grant: SlotReservationProof,
    ) {
        let child = send.generation.child;
        let attempt = grant.live_id_for(child).and_then(|id| {
            self.state
                .lock()
                .runs
                .get(&child)
                .and_then(|run| ResumeAttempt::new(run, id))
        });
        let Some(attempt) = attempt.filter(|attempt| attempt.key == send.generation) else {
            send.refused("reservation_stale");
            return;
        };
        let ctx = RequestCtx {
            cancel: self.deps.shutdown.child_token(),
            ..RequestCtx::internal()
        };
        let sent = self
            .send_person(
                (&ctx, send.origin),
                attempt,
                send.receipt.turn,
                send.input,
                &send.options,
            )
            .await;
        send.receipt.remember(sent);
    }

    async fn send_person(
        self: Arc<Self>,
        request: (&RequestCtx, OpenOrigin),
        attempt: ResumeAttempt,
        turn: TurnId,
        input: TurnInput,
        options: &SendOptions,
    ) -> ServiceResult<TurnId> {
        let child = attempt.key.child;
        let source = Some(super::state::Continuation::Person);
        let (claim, sent) = match self.claim_continuation(attempt, source).await {
            Ok(claim) => {
                #[cfg(test)]
                self.gates.person_wake_claimed.pause(child).await;
                let sent = self
                    .sessions
                    .send_person_continuation(
                        request,
                        child,
                        turn,
                        input,
                        options,
                        Arc::new(FollowupDispatch {
                            capacity: None,
                            retry_cancel: None,
                            owner: Arc::downgrade(&self),
                            attempt,
                            deadline: None,
                            followups: Arc::default(),
                        }),
                    )
                    .await;
                (claim, sent)
            }
            Err(error) => (None, Err(error)),
        };
        let Some(error) = sent.as_ref().err().filter(|error| error.not_sent) else {
            return sent;
        };
        let retry = claim.and_then(|(wake, scope)| {
            let mut state = self.state.lock();
            let run = state.runs.get_mut(&child)?;
            let proof = run.owned_wait.filter(|proof| {
                attempt.can_send(run)
                    && (run.turn_life, run.rec.root, run.background_epoch) == scope
                    && proof.key == wake.predecessor
                    && proof.turn == wake.waiting.stamp
                    && proof.evidence == EndEvidence::Waiting(wake.waiting.wait)
            })?;
            let wait = run.background_wait.as_mut()?;
            if (wait.epoch, wait.proof) != (scope.2, Some(proof)) {
                return None;
            }
            let (notify, retry) = tokio::sync::mpsc::channel(1);
            wait.wake_undo = Some(notify);
            Some(retry)
        });
        let (blocked, waiting) = tokio::sync::oneshot::channel();
        let mut restore = Box::pin(async move {
            if let Some((claim, ..)) = claim.as_ref() {
                self.restore_continuation(claim, retry.map(|retry| (retry, blocked)))
                    .await?;
            }
            let launched =
                self.undo_wake_locked(&mut self.state.lock(), child, attempt.reservation);
            self.launch(launched);
            Ok::<_, ServiceError>(())
        });
        if error.unsent_cause != Some(crate::error::UnsentCause::WaitExpiryCheck) {
            tokio::select! {
                result = &mut restore => return result.and(sent),
                Ok(()) = waiting => {}
            }
        }
        tokio::spawn(async move {
            if let Err(error) = restore.await {
                tracing::warn!(session = %child, %error, "could not restore delegate wait");
            }
        });
        sent
    }
}
