use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::{SessionId, TurnId};
use fleet_protocol::request::{SendOptions, SendTurnIfBusy, TurnInput};
use fleet_store::broker_delivery::{GenerationId, WakeReservation};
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

/// A slot grant for a held message that is ready to start.
#[derive(Debug)]
pub struct HeldContinuation {
    pub(crate) fence: Arc<FollowupDispatch>,
    claim: Option<Box<WakeReservation>>,
}

#[derive(Debug)]
pub enum HeldSlot {
    Ready(Option<HeldContinuation>),
    Wait(GenerationId, watch::Receiver<()>),
}

impl HeldContinuation {
    pub(crate) async fn refused(self) {
        if let Some(inner) = self.fence.owner.upgrade() {
            inner
                .release_held_slot(self.fence.attempt, self.claim)
                .await;
        }
    }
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
        if let Some(key) = &ctx.meta.idempotency_key {
            self.send_keyed_continuation(ctx, child, input, options, if_busy, key)
                .await
        } else if ctx.may_hold_turn() {
            let key = TurnId::new().to_string().into();
            self.send_keyed_continuation(ctx, child, input, options, if_busy, &key)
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
                        if state
                            .trees
                            .get(&root)
                            .is_some_and(|tree| tree.queue.len() >= caps.queue)
                            || !state.bytes_fit(bytes, caps.budget)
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
        let Some(attempt) =
            inner.reserve_person_slot(&mut inner.state.lock(), child, if_busy, false)?
        else {
            return Ok(None);
        };
        inner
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

pub(crate) fn check_held_caller(person: bool, active_delegate: bool) -> ServiceResult<()> {
    if !person && active_delegate {
        return Err(
            ServiceError::conflict("The delegate requires a person to continue its turn")
                .not_sent(),
        );
    }
    Ok(())
}

impl Inner {
    fn reserve_person_slot(
        &self,
        state: &mut State,
        child: SessionId,
        if_busy: SendTurnIfBusy,
        held: bool,
    ) -> ServiceResult<Option<ResumeAttempt>> {
        let Some(record) = waiting(state, child) else {
            if held && state.runs.contains_key(&child) {
                return Err(slot_busy(if_busy));
            }
            return Ok(None);
        };
        let root = record.root;
        if needs_slot_queue(state, root, child, self.limits().tree_concurrency_cap()) {
            return Err(slot_busy(if_busy));
        }
        let issuer = self.reservation_issuer.read();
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
        Ok(Some(attempt))
    }

    pub(super) async fn admit_held_continuation(
        self: &Arc<Self>,
        child: SessionId,
        person: bool,
        expected: Option<GenerationId>,
    ) -> ServiceResult<HeldSlot> {
        if self.delivery.get().is_none() {
            return Ok(HeldSlot::Ready(None));
        }
        let attempt = {
            let mut state = self.state.lock();
            let run = state.runs.get(&child);
            if expected.is_some() && run.map(|run| GenerationId::from(&run.rec)) != expected {
                return Err(ServiceError::conflict("the delegate changed").not_sent());
            }
            let Some(run) = run else {
                return Ok(HeldSlot::Ready(None));
            };
            let generation = GenerationId::from(&run.rec);
            let root = run.rec.root;
            check_held_caller(person, true)?;
            match self.reserve_person_slot(&mut state, child, SendTurnIfBusy::Reject, true) {
                Ok(Some(attempt)) => attempt,
                Ok(None) => return Ok(HeldSlot::Ready(None)),
                Err(error) if error.code == fleet_protocol::error::ErrorCode::ResourceExhausted => {
                    let wake = state
                        .trees
                        .entry(root)
                        .or_default()
                        .held_slot_changed
                        .get_or_insert_with(|| watch::Sender::new(()))
                        .subscribe();
                    return Ok(HeldSlot::Wait(generation, wake));
                }
                Err(error) => return Err(error.not_sent()),
            }
        };
        let (claim, result) = match self.prepare_continuation(attempt) {
            Ok(Some((wake, command))) => (Some(wake), self.write_continuation(command).await),
            Ok(None) => (None, Ok(())),
            Err(error) => (None, Err(error)),
        };
        let claim = claim.map(Box::new);
        match result {
            Ok(()) => Ok(HeldSlot::Ready(Some(HeldContinuation {
                fence: Arc::new(FollowupDispatch {
                    owner: Arc::downgrade(self),
                    attempt,
                    deadline: None,
                    followups: Arc::default(),
                }),
                claim,
            }))),
            Err(error) => {
                self.release_held_slot(attempt, claim).await;
                Err(error.not_sent())
            }
        }
    }

    async fn release_held_slot(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        claim: Option<Box<WakeReservation>>,
    ) {
        if self
            .release_person_slot(attempt, claim.as_deref())
            .await
            .is_ok()
        {
            return;
        }
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let mut delay = Duration::from_millis(50);
            loop {
                tokio::select! {
                    () = inner.deps.shutdown.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                if !Self::owns_wake(&inner.state.lock(), attempt.key.child, attempt.reservation)
                    || inner
                        .release_person_slot(attempt, claim.as_deref())
                        .await
                        .is_ok()
                {
                    return;
                }
                delay = (delay * 2).min(Duration::from_secs(2));
            }
        });
    }

    async fn release_person_slot(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        claim: Option<&WakeReservation>,
    ) -> ServiceResult<()> {
        if let Some(claim) = claim {
            self.restore_continuation(claim).await?;
        }
        let launched = self.undo_wake_locked(
            &mut self.state.lock(),
            attempt.key.child,
            attempt.reservation,
        );
        self.launch(launched);
        Ok(())
    }
    async fn person_receiver_reachable(&self, child: SessionId) -> ServiceResult<bool> {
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
        self: &Arc<Self>,
        request: (&RequestCtx, OpenOrigin),
        attempt: ResumeAttempt,
        turn: TurnId,
        input: TurnInput,
        options: &SendOptions,
    ) -> ServiceResult<TurnId> {
        let child = attempt.key.child;
        let (claim, sent) = match self.claim_continuation(attempt).await {
            Ok(claim) => {
                let sent = self
                    .sessions
                    .send_person_continuation(
                        request,
                        child,
                        turn,
                        input,
                        options,
                        Arc::new(FollowupDispatch {
                            owner: Arc::downgrade(self),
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
        if sent.as_ref().is_err_and(|error| error.not_sent) {
            self.release_person_slot(attempt, claim.as_ref()).await?;
        }
        sent
    }
}
