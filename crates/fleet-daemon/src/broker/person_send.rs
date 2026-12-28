use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::event::ContentBlock;
use fleet_core::{SessionId, TurnId};
use fleet_protocol::SessionStateKind::{AwaitingApproval, Running};
use fleet_protocol::request::{SendOptions, SendTurnIfBusy, TurnInput};
use fleet_store::broker_delivery::SendBinding;
use fleet_store::broker_delivery::{
    GenerationId, PersonVerdict, PersonWake, person_verdict, person_wake_session,
};
use fleet_store::slot_reservation::SlotReservationProof;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use super::state::{Caps, Job, State};
use super::{Broker, FollowupDispatch, Inner, ResumeAttempt};
use crate::ctx::{Caller, HoldPolicy, OpenOrigin, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::sessions::Activity;

const MAX_PERSON_SEND_RECEIPTS: usize = 4096;
const PERSON_SEND_REPLAY_WINDOW: Duration = Duration::from_mins(10);
/// An agent may take two minutes to open. Then the text gets an answer in any case.
const SEND_WAIT: Duration = Duration::from_mins(3);
/// A chat that hangs takes the notice later.
const NOTICE_WAIT: Duration = Duration::from_secs(30);
pub(crate) const QUEUED_NOT_SENT: &str = "queued_send_not_sent";
const UNCONFIRMED: &str = "Fleet does not know yet if this was sent. Look at the chat first.";

pub(crate) enum PersonSendResponse {
    Started(TurnId),
    Replayed(TurnId),
    QueueReplay(TurnId, u32),
    Queued { turn: TurnId, queue_position: u32 },
}

pub(super) struct PersonSendReceipt {
    pub(super) wake: PersonWake,
    verdict: watch::Sender<Option<(Instant, ServiceResult<TurnId>)>>,
}

impl PersonSendReceipt {
    fn queue_position(&self, child: SessionId, state: &super::state::State) -> Option<u32> {
        let root = state.runs.get(&child)?.rec.root;
        let position = state.trees.get(&root)?.queue.iter().position(
            |job| matches!(job, Job::Person(send) if send.receipt.wake.turn == self.wake.turn),
        )?;
        u32::try_from(position + 1).ok()
    }

    /// It may still go, or it went and nobody knows.
    fn unclear(&self) -> bool {
        matches!(&*self.verdict.borrow(), Some((_, Err(error))) if !error.not_sent)
    }

    pub(super) fn waits(&self) -> bool {
        self.verdict.borrow().is_none()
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
    /// The texts before it that had no answer yet.
    older: Vec<Arc<PersonSendReceipt>>,
    inner: Weak<Inner>,
}

impl PersonSend {
    /// The queue gave it back, so it never went. `None`: its run is over, and it gets a turn of its own.
    pub(super) fn refused(self, reason: Option<&'static str>) {
        if let Some(inner) = self.inner.upgrade() {
            tokio::spawn(async move { inner.unqueue_person(self, reason).await });
        }
    }

    /// The texts go, or are shown in the chat, in the order in which the person wrote them.
    /// An older text that may still go stops this one.
    async fn after_older(&self) -> ServiceResult<()> {
        while self.older.iter().any(|text| text.waits()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if self.older.iter().any(|text| text.unclear()) {
            let why = "an earlier message has no clear answer";
            return Err(ServiceError::conflict(why).not_sent());
        }
        Ok(())
    }
}

impl Broker {
    pub(crate) async fn claim_slack_send(
        &self,
        (origin, account, command): (&str, &str, &str),
        (worktree, thread, message): (fleet_core::WorktreeId, &str, &str),
    ) -> ServiceResult<(Option<crate::sessions::OwnedSend>, Option<SessionId>)> {
        let inner = &self.inner;
        if !inner.deps.config.delegation || inner.delivery.get().is_none() {
            return Ok((None, None));
        }
        let sender = serde_json::to_vec(&("slack", origin, account, command))
            .map_err(|_| ServiceError::invalid("invalid Slack command"))?;
        let key = Sha256::new()
            .chain_update([0xfd])
            .chain_update(sender)
            .finalize()
            .into();
        let target = serde_json::to_vec(&(worktree, thread, message))
            .map_err(|_| ServiceError::invalid("invalid Slack target"))?;
        let binding = SendBinding {
            hosted: false,
            hosted_message: None,
            key,
            request: Sha256::digest(target).into(),
        };
        let owner = Arc::new(inner.send_keys.lock(format!("slack:{key:?}")).await);
        let request = binding.request;
        let stored = inner
            .deps
            .store
            .read(move |db| {
                let Some(chat) = person_wake_session(db, key)? else {
                    return Ok(None);
                };
                Ok(Some((chat, person_verdict(db, chat, key, request)?)))
            })
            .await?;
        let replay = match stored {
            Some((chat, verdict)) => {
                Self::claimed_turn(verdict.as_ref())?;
                Some(chat)
            }
            None => None,
        };
        Ok((Some((binding, owner)), replay))
    }

    /// The queue ends with this process: each text of the person in it becomes a notice.
    pub(crate) async fn end_queued_texts(&self) {
        self.inner.reservation_issuer.write().take(); // From here no new text can come in.
        let state = &self.inner.state;
        for tree in state.lock().trees.values_mut() {
            for job in std::mem::take(&mut tree.queue) {
                match job {
                    Job::Person(send) => send.refused(Some("send_cancelled: Fleet stopped")),
                    other => tree.queue.push_back(other),
                }
            }
        }
        // Also the texts on their way. An answer comes after its notice is saved.
        let waits = |text: &&Arc<PersonSendReceipt>| text.waits();
        let texts = || state.lock().person_receipts.values().filter(waits).count();
        let ended = tokio::time::timeout(Duration::from_secs(2), async {
            while texts() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        if ended.await.is_err() {
            tracing::warn!(texts = texts(), "Fleet stops before each text has a notice");
        }
    }

    pub(crate) async fn hosted_send(
        &self,
        request: &crate::canopy::remote::HostedSend,
        sender: (String, String),
        guard: crate::reach::SendGuard,
        commit: crate::reach::CommitCheck,
    ) -> Result<crate::canopy::remote::HostedStart, crate::canopy::remote::HostedError> {
        use crate::canopy::remote::{HostedError, HostedStart as Start};
        use HostedError::{Busy, Missing, Refused, Unconfirmed};
        use fleet_protocol::SessionStateKind::{Failed, Parked, Starting, Stopped};
        use fleet_protocol::response::TurnReplay;
        let inner = &self.inner;
        let id = request.chat;
        if inner.delivery.get().is_none()
            || request.command.is_empty()
            || !fleet_core::remote::valid_hosted_message_id(&request.message)
            || request.text.trim().is_empty()
        {
            return Err(Refused);
        }
        let sender = ("hosted", sender, &request.command);
        let encoded = serde_json::to_vec(&sender).map_err(|_| Refused)?;
        let hash = Sha256::new().chain_update([0xfe]);
        let key = hash.chain_update(encoded).finalize().into();
        let payload = (&request.message, &request.text);
        let bytes = serde_json::to_vec(&payload).map_err(|_| Refused)?;
        let fingerprint = Sha256::digest(bytes).into();
        let scope = format!("{id}:{key:?}");
        let (owner, joined) = match inner.send_keys.try_lock(scope.clone()) {
            Some(lock) => (Arc::new(lock), false),
            None => (Arc::new(inner.send_keys.lock(scope).await), true),
        };
        guard().await.map_err(|_| Missing)?;
        let sessions = &inner.sessions;
        let store = &inner.deps.store;
        let lookup = || store.read(move |db| person_verdict(db, id, key, fingerprint));
        let mut stored = lookup().await.map_err(|_| Unconfirmed)?;
        let mut sent = None;
        if stored.is_none() && !joined {
            if sessions.activity(id) != Activity::Free {
                return Err(Busy);
            }
            let mut ctx = RequestCtx::internal();
            ctx.caller = crate::ctx::Caller::Remote(crate::ctx::RemoteCaller { controller: None });
            let mut input =
                TurnInput::text(&request.text).from_origin(fleet_core::handoff::InputOrigin::Fleet);
            input.meta.set_source(ctx.sent_source(None).ok_or(Refused)?);
            let binding = SendBinding {
                hosted: true,
                hosted_message: Some(request.message.clone()),
                key,
                request: fingerprint,
            };
            let owned = Some((binding, owner.clone()));
            let send = sessions.send_checked(&ctx, id, input, guard.clone(), commit, owned);
            sent = Some(match send.await {
                Ok(turn) => turn,
                Err(error) => match error.actual_state {
                    Some(Starting | Running | AwaitingApproval) => return Err(Busy),
                    Some(Parked | Stopped | Failed) => return Err(HostedError::NotRunning),
                    None if error.not_sent && error.message == "hosted_message_in_use" => {
                        return Err(HostedError::MessageIdInUse);
                    }
                    None if error.message == crate::sessions::RESTART_REFUSAL => {
                        return Err(HostedError::Continuing);
                    }
                    state if state.is_some() || error.not_sent => return Err(Refused),
                    _ => return Err(Unconfirmed),
                },
            });
            stored = lookup().await.map_err(|_| Unconfirmed)?;
        }
        let mut idle = false;
        while !idle && matches!(stored, Some(PersonVerdict::Unknown)) {
            idle = sessions.activity(id) == Activity::Free;
            tokio::time::sleep(Duration::from_millis(50)).await;
            stored = lookup().await.map_err(|_| Unconfirmed)?;
        }
        let result = match stored.ok_or(Refused)? {
            PersonVerdict::Sent(turn) if sent == Some(turn) => return Ok(Start::Started(turn)),
            PersonVerdict::Sent(turn) => match sessions.turn_replay(id, turn).await {
                Ok(TurnReplay::EndUnknown) => Err(HostedError::EndUnknown),
                Ok(_) => Ok(Start::Replay(turn)),
                Err(_) => Err(Unconfirmed),
            },
            PersonVerdict::Mismatch => Err(HostedError::Mismatch),
            PersonVerdict::Unknown => Err(Unconfirmed),
        };
        guard().await.map_err(|_| Missing)?;
        result
    }

    pub(crate) async fn route_send(
        &self,
        ctx: &RequestCtx,
        child: SessionId,
        input: &TurnInput,
        options: &SendOptions,
        if_busy: SendTurnIfBusy,
        binding: &mut Option<crate::sessions::OwnedSend>,
    ) -> ServiceResult<Option<PersonSendResponse>> {
        if self.inner.delivery.get().is_none() {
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
            self.send_keyed_continuation(ctx, child, input, options, if_busy, (key, binding))
                .await
        } else {
            self.send_unkeyed_continuation(ctx, child, input, options, if_busy)
                .await
                .map(|turn| turn.map(PersonSendResponse::Started))
        }
    }

    pub(crate) async fn stored_send(
        &self,
        child: SessionId,
        binding: &SendBinding,
        original: Option<&ServiceError>,
    ) -> ServiceResult<Option<TurnId>> {
        let store = &self.inner.deps.store;
        let (key, request) = (binding.key, binding.request);
        let stored = store
            .read(move |conn| person_verdict(conn, child, key, request))
            .await;
        if let Some(error) = original
            && error.message != "send_key_in_use"
            && matches!(stored, Err(_) | Ok(None | Some(PersonVerdict::Unknown)))
        {
            let mut error = error.clone();
            if !error.not_sent && matches!(stored, Ok(Some(PersonVerdict::Unknown))) {
                error.message.push('\n');
                error.message.push_str(UNCONFIRMED);
            }
            return Err(error);
        }
        match stored? {
            None if original.is_none() => Ok(None),
            verdict => Self::claimed_turn(verdict.as_ref()).map(Some),
        }
    }

    fn claimed_turn(verdict: Option<&PersonVerdict>) -> ServiceResult<TurnId> {
        match verdict {
            Some(PersonVerdict::Sent(turn)) => Ok(*turn),
            Some(PersonVerdict::Mismatch) => Err(mismatch()),
            None | Some(PersonVerdict::Unknown) => Err(ServiceError::unavailable(UNCONFIRMED)),
        }
    }

    async fn send_keyed_continuation(
        &self,
        ctx: &RequestCtx,
        child: SessionId,
        input: &TurnInput,
        options: &SendOptions,
        if_busy: SendTurnIfBusy,
        (key, ordinary): (&CompactString, &mut Option<crate::sessions::OwnedSend>),
    ) -> ServiceResult<Option<PersonSendResponse>> {
        let inner = &self.inner;
        let mut hash = Sha256::new();
        if !ctx.caller.is_person() {
            let Some(sender) = ctx.caller.session() else {
                return Ok(None);
            };
            hash.update([0xff]);
            hash.update(sender.as_bytes());
        }
        let digest = hash.chain_update(key.as_bytes()).finalize().into();
        let scope = format!("{child}:{digest:?}");
        let owner = if let Some(guard) = inner.send_keys.try_lock(scope.clone()) {
            guard
        } else {
            #[cfg(test)]
            inner.gates.person_key_busy.pause(child).await;
            inner.send_keys.lock(scope).await
        };
        let key = (child, key.clone());
        let encoded = serde_json::to_vec(&(input, options)).map_err(|_| {
            ServiceError::invalid("the send input cannot be compared with an earlier request")
        })?;
        let bytes = encoded.len();
        let fingerprint = Sha256::digest(encoded).into();
        let binding = SendBinding {
            hosted: false,
            hosted_message: None,
            key: digest,
            request: fingerprint,
        };
        let probe = |state: &mut State| {
            if !ctx.caller.is_person() {
                return None;
            }
            if let Some(receipt) = state.person_receipts.get(&key) {
                if receipt.expired(Instant::now()) {
                    state.person_receipts.remove(&key);
                    return None;
                }
                let position = ctx
                    .queued_turn_replies
                    .then(|| receipt.queue_position(child, state))
                    .flatten();
                return Some((Arc::clone(receipt), position));
            }
            None
        };
        let mut live = probe(&mut inner.state.lock());
        if live.is_none() {
            let stored = self.stored_send(child, &binding, None).await;
            #[cfg(test)]
            inner.gates.person_key_read.pause(child).await;
            live = probe(&mut inner.state.lock());
            let candidate = live.is_none()
                && ctx.caller.is_person()
                && matches!(stored, Ok(None))
                && options.if_state.as_ref().is_none_or(|states| {
                    states
                        .iter()
                        .any(|state| !matches!(state, Running | AwaitingApproval))
                })
                && inner.sessions.activity(child) == Activity::Free
                && waiting(&inner.state.lock(), child).is_some();
            let reachable = if candidate {
                inner.person_receiver_reachable(child).await
            } else {
                Ok(false)
            };
            let mut state = inner.state.lock();
            live = live.or_else(|| probe(&mut state));
            if live.is_none() {
                if let Some(turn) = stored? {
                    return Ok(Some(PersonSendResponse::Replayed(turn)));
                }
                if !reachable? {
                    let passes = !options.steer && !unanswered(&state, child).is_empty();
                    if ctx.caller.is_person() && passes {
                        let why = "receiver_busy: not sent. An earlier message goes first. Send it again.";
                        return Err(ServiceError::conflict(why).not_sent());
                    }
                    if ctx.meta.idempotency_key.is_some() {
                        *ordinary = Some((binding, Arc::new(owner)));
                    }
                    return Ok(None);
                }
            }
        }
        let mut replay = true;
        let (receipt, position) = if let Some(live) = live {
            live
        } else {
            let store = inner.sessions.attachment_store();
            let files = Some(input.attachments.clone());
            let uploads = store.staged_uploads(child, files).await;
            let (receipt, launched, position) = {
                let mut state = inner.state.lock();
                let (receipt, launched) =
                    if let Some(receipt) = state.person_receipts.get(&key).cloned() {
                        (receipt, Vec::new())
                    } else {
                        let uploads = uploads?;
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
                        let issuer = issuer.as_ref().ok_or_else(ServiceError::shutting_down)?;
                        if let Some((wait, _)) = retry {
                            state.remove_retry(root, child, wait);
                        }
                        replay = false;
                        let receipt = Arc::new(PersonSendReceipt {
                            wake: PersonWake {
                                turn: TurnId::new(),
                                key: digest,
                                request: fingerprint,
                            },
                            verdict: watch::channel(None).0,
                        });
                        let older = unanswered(&state, child);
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
                                older,
                                inner: Arc::downgrade(inner),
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
        drop(owner);
        if receipt.wake.request != fingerprint {
            return Err(mismatch());
        }
        if let Some(queue_position) = position {
            if replay {
                return Ok(Some(PersonSendResponse::QueueReplay(
                    receipt.wake.turn,
                    queue_position,
                )));
            }
            return Ok(Some(PersonSendResponse::Queued {
                turn: receipt.wake.turn,
                queue_position,
            }));
        }
        let result = receipt.wait(ctx, inner).await;
        let replay = replay || matches!(result, Ok(turn) if turn != receipt.wake.turn);
        if !replay {
            return result.map(|turn| Some(PersonSendResponse::Started(turn)));
        }
        if result.as_ref().is_err_and(|error| !error.not_sent)
            && let Some(PersonVerdict::Sent(turn)) = inner
                .deps
                .store
                .read(move |conn| person_verdict(conn, child, digest, fingerprint))
                .await?
            && turn == receipt.wake.turn
        {
            return Ok(Some(PersonSendResponse::Replayed(turn)));
        }
        result.map(|turn| Some(PersonSendResponse::Replayed(turn)))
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
                None,
                Ok(()),
                input.clone(),
                options,
            )
            .await
            .map(Some)
    }
}

/// The whole text of a message, for a notice.
pub(crate) fn person_text(input: &TurnInput) -> String {
    let blocks = input.content.iter().filter_map(|block| match block {
        ContentBlock::Text { text } => Some(text.as_str()),
        _ => None,
    });
    blocks.collect::<Vec<_>>().join("\n")
}

fn mismatch() -> ServiceError {
    ServiceError::conflict("operation_mismatch: this key was used with different text or options")
        .not_sent()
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

/// The texts for `child` that are queued or on their way.
fn unanswered(state: &State, child: SessionId) -> Vec<Arc<PersonSendReceipt>> {
    let texts = state.person_receipts.iter();
    let texts = texts.filter(|((id, _), text)| *id == child && text.waits());
    texts.map(|(_, text)| Arc::clone(text)).collect()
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
        let clear = send.after_older().await;
        let child = send.generation.child;
        let attempt = grant.live_id_for(child).and_then(|id| {
            self.state
                .lock()
                .runs
                .get(&child)
                .and_then(|run| ResumeAttempt::new(run, id))
        });
        let Some(attempt) = attempt.filter(|attempt| attempt.key == send.generation) else {
            send.refused(None);
            return;
        };
        let ctx = RequestCtx {
            cancel: self.deps.shutdown.child_token(),
            ..RequestCtx::internal()
        };
        let (origin, wake) = (send.origin, Some(send.receipt.wake));
        let (inner, input, options) = (Arc::clone(&self), send.input.clone(), send.options.clone());
        let sending = tokio::spawn(async move {
            inner
                .send_person((&ctx, origin), attempt, wake, clear, input, &options)
                .await
        });
        self.answer_person_send(send, sending).await;
    }

    async fn unqueue_person(self: Arc<Self>, send: PersonSend, reason: Option<&'static str>) {
        let (child, wake) = (send.generation.child, send.receipt.wake);
        let stops = self.state.lock().intents.contains_key(&child);
        let reason = reason.or_else(|| stops.then_some("send_cancelled: the delegate stops"));
        let clear = send.after_older().await;
        #[cfg(test)]
        self.gates.person_leaves.pause(child).await;
        let (inner, input, options) = (Arc::clone(&self), send.input.clone(), send.options.clone());
        let sending = tokio::spawn(async move {
            if let Some(reason) = reason {
                return Err(ServiceError::conflict(reason).not_sent());
            }
            clear?;
            let scope = format!("{child}:{:?}", wake.key);
            let owner = Arc::new(inner.send_keys.lock(scope).await);
            let binding = SendBinding {
                hosted: false,
                hosted_message: None,
                key: wake.key,
                request: wake.request,
            };
            let ctx = RequestCtx {
                cancel: inner.deps.shutdown.child_token(),
                caller: Caller::Person,
                ..RequestCtx::internal()
            };
            let queued = (HoldPolicy::Never, Some((binding, owner)), Some(wake.turn));
            let sent = inner
                .sessions
                .submit_send(&ctx, child, input, options, None, queued);
            sent.await.map(|(turn, _)| turn)
        });
        self.answer_person_send(send, sending).await;
    }

    /// The text gets an answer also when its send hangs or panics.
    async fn answer_person_send(
        self: &Arc<Self>,
        send: PersonSend,
        mut sending: tokio::task::JoinHandle<ServiceResult<TurnId>>,
    ) {
        let none = || Err(ServiceError::unavailable("Fleet got no answer"));
        let sent = tokio::time::timeout(SEND_WAIT, &mut sending).await;
        let late = sent.is_err();
        let sent = sent.map_or_else(|_| none(), |sent| sent.unwrap_or_else(|_| none()));
        self.end_person_send(&send, sent).await;
        // It is not cut off: at its real end it gives its slot and its wait back.
        if late && let Ok(sent) = sending.await {
            send.receipt.remember(sent);
        }
    }

    /// Keeps the answer for the key. If nobody waits for it, the chat says that the text did not go.
    async fn end_person_send(self: &Arc<Self>, send: &PersonSend, sent: ServiceResult<TurnId>) {
        if let Err(error) = &sent
            && send.receipt.verdict.receiver_count() == 0
        {
            let text = person_text(&send.input);
            let state = ["did not get", "may have"][usize::from(!error.not_sent)];
            let next = crate::scheduled::NEXT_STEP[usize::from(!error.not_sent)];
            let why = &error.message;
            let line = format!("The agent {state} your queued message ({why}). {next}\n\n{text}");
            let (inner, child) = (Arc::clone(self), send.generation.child);
            let told = tokio::spawn(async move {
                // While Fleet stops, a chat that closes takes none. The end of the process ends this.
                let say = || inner.capacity_notice(child, QUEUED_NOT_SENT, line.clone());
                while !say().await && inner.closing() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            let _ = tokio::time::timeout(NOTICE_WAIT, told).await;
        }
        send.receipt.remember(sent);
    }

    async fn send_person(
        self: Arc<Self>,
        request: (&RequestCtx, OpenOrigin),
        attempt: ResumeAttempt,
        person: Option<PersonWake>,
        clear: ServiceResult<()>,
        input: TurnInput,
        options: &SendOptions,
    ) -> ServiceResult<TurnId> {
        let child = attempt.key.child;
        let source = Some(super::state::Continuation::Person);
        let claim = match clear {
            Ok(()) => self.claim_wake(attempt, source, person).await,
            Err(older) => Err(older),
        };
        let (claim, sent) = match claim {
            Ok(claim) => {
                #[cfg(test)]
                self.gates.person_wake_claimed.pause(child).await;
                let sent = self
                    .sessions
                    .send_person_continuation(
                        request,
                        child,
                        person.map_or_else(TurnId::new, |send| send.turn),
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
        let Err(error) = &sent else {
            return sent;
        };
        if claim.is_none() && !error.not_sent {
            return sent;
        }
        let collision = person
            .filter(|_| claim.is_none() && error.message == "send_key_in_use")
            .map(|wake| (self.deps.store.clone(), wake));
        let (blocked, waiting) = tokio::sync::oneshot::channel();
        let restore = tokio::spawn(async move {
            if let Some(claim) = &claim
                && let Err(error) = self.restore_continuation(claim, Some(blocked)).await
            {
                tracing::warn!(session = %child, %error, "could not restore delegate wait");
                return;
            }
            let launched =
                self.undo_wake_locked(&mut self.state.lock(), child, attempt.reservation);
            self.launch(launched);
            // A report that came due during this start looks again.
            self.arm_notice(child);
        });
        if error.not_sent && error.unsent_cause != Some(crate::error::UnsentCause::WaitExpiryCheck)
        {
            tokio::select! {
                _ = restore => {}
                Ok(()) = waiting => {}
                () = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
        if let Some((store, wake)) = collision {
            let verdict = store
                .read(move |conn| person_verdict(conn, child, wake.key, wake.request))
                .await?;
            return Broker::claimed_turn(verdict.as_ref());
        }
        sent
    }
}
