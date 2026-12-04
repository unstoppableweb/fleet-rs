use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::event::{EventKind, Notice, Provenance, Severity, TurnInput};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_harness::{CloseMode, LaunchCancellation};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::SendOptions;
use tokio_util::sync::CancellationToken;

use super::super::{admission::Wait, env::Env, open::OpenRequest, ops::TurnPlan};
use super::{
    Actor, CallError, ClosePolicy, Command, ExplicitSteer, FirstTurn, HandoffParkCmd,
    StartTurnOutcome, TurnAdditions,
};
use crate::attachments::ReferenceScope;
use crate::broker::{HeldContinuation, HeldSlot};
use crate::ctx::OpenOrigin;
use crate::error::ServiceError;
use crate::reach::SendGuard;
use crate::scheduled::UsageMark;

const MAX_MESSAGES: u8 = 8;
const MAX_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub(super) struct HeldMessage {
    pub(super) turn: TurnId,
    pub(super) input: TurnInput,
    pub(super) provenance: Provenance,
    pub(super) guard: Option<SendGuard>,
    pub(super) origin: OpenOrigin,
    pub(super) options: SendOptions,
    pub(super) usage: UsageMark,
}

#[derive(Default)]
pub(super) struct HeldMessages {
    messages: VecDeque<(HeldMessage, usize)>,
    bytes: usize,
    ready: bool,
    unknown: Option<TurnId>,
    wait: Option<tokio::sync::watch::Receiver<()>>,
    generation: Option<fleet_store::broker_delivery::GenerationId>,
}

pub(in crate::sessions) struct HeldTransfer {
    queue: parking_lot::Mutex<Option<Box<HeldMessages>>>,
    pub(in crate::sessions) cancel: LaunchCancellation,
    pub(in crate::sessions) handoff: Option<ItemId>,
}

impl HeldTransfer {
    pub(in crate::sessions) fn count(&self) -> u8 {
        self.queue.lock().as_ref().map_or(0, |held| {
            u8::try_from(held.messages.len()).unwrap_or(MAX_MESSAGES)
        })
    }
}

enum HeldStart {
    Accepted,
    Reopen(Option<ItemId>, Option<HeldContinuation>),
    Waiting,
}

enum HeldDisposition {
    Held,
    Delivered,
    Refused(ErrorCode),
    Unknown,
    Cancelled,
}

fn refusal_reason(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::StateMismatch => "the session state does not match the request",
        ErrorCode::Unauthorized => "the request is not permitted",
        ErrorCode::InvalidRequest => "the input is not valid",
        ErrorCode::Unsupported => "the operation is not supported",
        _ => "the session could not accept the message",
    }
}

impl HeldDisposition {
    fn notice(self, turn: TurnId) -> Notice {
        let severity = match self {
            Self::Held | Self::Delivered => Severity::Info,
            _ => Severity::Warning,
        };
        let (code, message) = match self {
            Self::Held => ("message_held", "Queued for next turn".into()),
            Self::Delivered => (
                "held_message_delivered",
                "Queued message was delivered.".into(),
            ),
            Self::Refused(code) => (
                "held_message_refused",
                format!("Queued message did not start: {}.", refusal_reason(code)),
            ),
            Self::Unknown => (
                "held_message_unknown",
                "Delivery unknown. Check the transcript before sending again.".into(),
            ),
            Self::Cancelled => (
                "held_message_cancelled",
                "Queued message was not sent.".into(),
            ),
        };
        Notice {
            severity,
            code: code.into(),
            message: format!("{turn}: {message}"),
            limit: None,
            compaction: None,
        }
    }
}

impl Actor {
    pub(super) fn can_hold_message(&self) -> bool {
        self.is_busy()
            && !self.caps.steer_mid_turn
            && self.compact_hold.is_none()
            && crate::endpoints::is_antigravity(&self.live.row.lock().harness)
    }

    pub(super) async fn steer_or_hold(
        &mut self,
        input: TurnInput,
        provenance: &Provenance,
        guard: Option<SendGuard>,
        explicit: ExplicitSteer,
    ) -> Result<Option<TurnId>, CallError> {
        self.check_steer_available()?;
        if let Some(usage) = explicit.hold_usage
            && self.can_hold_message()
        {
            let turn = TurnId::new();
            self.hold_message(HeldMessage {
                turn,
                input,
                provenance: provenance.clone(),
                guard,
                origin: explicit.origin,
                options: SendOptions::default(),
                usage,
            })
            .await?;
            return Ok(Some(turn));
        }
        let receiver = {
            let row = self.live.row.lock();
            ReferenceScope::new(&row, row.harness.kind)
        };
        let (input, undo) = self
            .env
            .resolve_send(self.id, input, &self.caps, false, receiver)
            .await?
            .into_parts();
        let result = match self.preflight_explicit_steer(&input) {
            Ok(()) => self.steer(input, provenance, guard).await,
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.env.attachments.undo(undo).await;
        }
        result.map(|()| None)
    }

    pub(super) async fn hold_message(&mut self, message: HeldMessage) -> Result<(), CallError> {
        self.env.check_open().map_err(ServiceError::not_sent)?;
        if message.provenance != Provenance::Human {
            self.env
                .source_uses
                .check_priority(self.id)
                .map_err(ServiceError::not_sent)?;
        }
        if let Some(guard) = &message.guard {
            self.env
                .deps
                .credentials
                .settled_check(|| guard())
                .await
                .map_err(ServiceError::not_sent)?;
        }
        if self.live.row.lock().hidden {
            return Err(super::super::tabs::hidden_conflict(self.id)
                .not_sent()
                .into());
        }
        if self
            .owned_turn
            .as_ref()
            .is_some_and(|owner| owner.submission_unknown)
            || self
                .held_messages
                .as_ref()
                .is_some_and(|held| held.unknown.is_some())
        {
            return Err(ServiceError::conflict(
                "Delivery unknown. Check the transcript before sending again.",
            )
            .not_sent()
            .into());
        }
        self.live
            .handle
            .preflight_compact_command(&message.input)
            .map_err(|error| ServiceError::from(error).not_sent())?;
        let count = self.live.held_count.load(Ordering::Relaxed);
        let overflow = || {
            ServiceError::exhausted(
                "The message was not sent. The hold would exceed the message limit.",
                100,
            )
            .not_sent()
        };
        if count >= MAX_MESSAGES {
            return Err(overflow().into());
        }
        let held = self.held_messages.get_or_insert_with(Box::default);
        let mut remaining = MAX_BYTES - held.bytes;
        serde_json::to_writer(&mut ByteLimit(&mut remaining), &message.input)
            .map_err(|_| overflow())?;
        let bytes = MAX_BYTES - held.bytes - remaining;
        held.bytes += bytes;
        let turn = message.turn;
        held.messages.push_back((message, bytes));
        self.live.held_count.store(count + 1, Ordering::Relaxed);
        self.held_notice(turn, HeldDisposition::Held);
        Ok(())
    }

    pub(super) fn release_held_messages(&mut self) {
        if let Some(held) = &mut self.held_messages {
            held.ready = true;
        }
    }

    pub(super) fn held_due(&self) -> bool {
        self.closing.is_none()
            && self.state == SessionState::Idle
            && !self.is_busy()
            && self.held_messages.as_ref().is_some_and(|held| {
                held.ready
                    && held.unknown.is_none()
                    && held.wait.is_none()
                    && !held.messages.is_empty()
            })
    }

    pub(super) async fn start_held_message(&mut self) {
        let Some(held) = &mut self.held_messages else {
            return;
        };
        let Some((message, _)) = held.messages.front() else {
            return;
        };
        let (turn, usage) = (message.turn, message.usage);
        let message = message.clone();
        held.ready = false;
        let result = match self.dispatch_held_message(message).await {
            Ok(HeldStart::Accepted) => Ok(()),
            Ok(HeldStart::Waiting) => return,
            Ok(HeldStart::Reopen(handoff, admission)) => {
                match self.park_for_held_message(handoff, admission).await {
                    Ok(()) => return,
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        };
        self.finish_held_message(turn, usage, result).await;
    }

    pub(super) async fn finish_held_message(
        &mut self,
        turn: TurnId,
        usage: UsageMark,
        result: Result<(), ServiceError>,
    ) {
        let disposition = match result {
            Ok(()) => HeldDisposition::Delivered,
            Err(ref error) if error.not_sent => HeldDisposition::Refused(error.code),
            Err(_) => HeldDisposition::Unknown,
        };
        if let Some(held) = &mut self.held_messages {
            held.generation = None;
            if let Some((_, bytes)) = held.messages.pop_front() {
                held.bytes -= bytes;
                self.live.held_count.fetch_sub(1, Ordering::Relaxed);
            }
            match disposition {
                HeldDisposition::Unknown => held.unknown = Some(turn),
                HeldDisposition::Refused(_) => held.ready = true,
                _ => {}
            }
            if held.messages.is_empty() && held.unknown.is_none() {
                self.held_messages = None;
            }
        }
        self.held_notice(turn, disposition);
        if result.is_ok() {
            self.env.supersede_usage_resume(self.id, Some(usage)).await;
        } else if result.is_err_and(|error| error.not_sent)
            && let Some(hooks) = self.env.hooks()
        {
            hooks.turn_refused(self.id, turn);
        }
    }

    async fn dispatch_held_message(
        &mut self,
        message: HeldMessage,
    ) -> Result<HeldStart, ServiceError> {
        let HeldMessage {
            turn,
            input,
            provenance,
            guard,
            origin,
            options,
            usage: _,
        } = message;
        self.env.check_open().map_err(ServiceError::not_sent)?;
        let person = provenance == Provenance::Human;
        if !person {
            self.env
                .source_uses
                .check_priority(self.id)
                .map_err(ServiceError::not_sent)?;
        }
        if let Some(guard) = &guard {
            guard().await.map_err(ServiceError::not_sent)?;
        }
        let admission = if self.live.row.lock().parent.is_some()
            && let Some(hooks) = self.env.hooks()
            && let Some(held) = &mut self.held_messages
        {
            match hooks
                .admit_held_continuation(self.id, person, held.generation)
                .await?
            {
                HeldSlot::Ready(admission) => admission,
                HeldSlot::Wait(generation, wake) => {
                    held.generation = Some(generation);
                    held.wait = Some(wake);
                    return Ok(HeldStart::Waiting);
                }
            }
        } else {
            None
        };
        let result = self
            .send_turn(
                turn,
                input,
                provenance,
                Some(&options),
                (None, None, false, false, person, false, origin),
                (
                    guard,
                    TurnAdditions {
                        dispatch_fence: admission.as_ref().map(|admission| admission.fence.clone()),
                        held_dispatch: true,
                        ..TurnAdditions::default()
                    },
                    CancellationToken::new(),
                    None,
                ),
            )
            .await;
        let result = match result {
            Ok(StartTurnOutcome::Started(_)) => {
                if person {
                    self.settle_async_questions(super::Unanswered::RepliedInChat, None);
                    self.sync_pending_plan().await;
                }
                Ok(HeldStart::Accepted)
            }
            Err(CallError::Reopen) if options.if_state.is_none() => {
                return Ok(HeldStart::Reopen(None, admission));
            }
            Ok(StartTurnOutcome::Handoff(pending)) => {
                return Ok(HeldStart::Reopen(Some(pending), admission));
            }
            Ok(StartTurnOutcome::RetryAfterUnsentEnd(error)) | Err(CallError::Busy(error)) => {
                Err(error.not_sent())
            }
            Err(CallError::Rejected(error)) => Err(error),
            Err(error) => Err(error.into_service(self.id).not_sent()),
            Ok(StartTurnOutcome::Held(_)) => {
                Err(ServiceError::conflict("The session cannot start the held message").not_sent())
            }
        };
        if result.as_ref().is_err_and(|error| error.not_sent)
            && let Some(admission) = admission
        {
            admission.refused().await;
        }
        result
    }

    async fn park_for_held_message(
        &mut self,
        handoff: Option<ItemId>,
        admission: Option<HeldContinuation>,
    ) -> Result<(), ServiceError> {
        let Some((message, _)) = self
            .held_messages
            .as_ref()
            .and_then(|held| held.messages.front())
        else {
            if let Some(admission) = admission {
                admission.refused().await;
            }
            return Err(CallError::Gone.into_service(self.id).not_sent());
        };
        let (reply, mut parked) = tokio::sync::oneshot::channel();
        let command = match handoff {
            Some(pending) => Command::HandoffPark(Box::new(HandoffParkCmd {
                pending,
                attachments: !message.input.attachments.is_empty(),
                guard: message.guard.clone(),
                reply,
            })),
            None => Command::Close {
                mode: CloseMode::Park,
                policy: ClosePolicy::RequestPark(message.origin),
                reply,
                ancestor: false,
                tree_stop: None,
            },
        };
        let transfer = Arc::new(HeldTransfer {
            queue: parking_lot::Mutex::default(),
            cancel: LaunchCancellation::new(self.env.deps.shutdown.child_token()),
            handoff,
        });
        self.env
            .held_opens
            .lock()
            .insert(self.id, Arc::clone(&transfer));
        self.held_parking = true;
        Box::pin(self.on_command(command)).await;
        self.held_parking = false;
        if self.close_reply.is_none() {
            self.env.held_opens.lock().remove(&self.id);
            if let Some(admission) = admission {
                admission.refused().await;
            }
            let error = parked
                .try_recv()
                .ok()
                .and_then(Result::err)
                .unwrap_or(CallError::Gone);
            return Err(error.into_service(self.id).not_sent());
        }
        *transfer.queue.lock() = self.held_messages.take();
        let env = Arc::clone(&self.env);
        let id = self.id;
        tokio::spawn(async move {
            let parked = parked.await.is_ok_and(|result| result.is_ok());
            env.resume_held_messages(id, transfer, admission, parked)
                .await;
        });
        Ok(())
    }

    pub(super) fn take_held_transfer(&mut self, first: &FirstTurn) -> Option<(TurnId, UsageMark)> {
        let held = first.held_transfer.as_ref()?.queue.lock().take()?;
        let (message, _) = held.messages.front()?;
        let key = (message.turn, message.usage);
        debug_assert_eq!(first.turn, key.0);
        let count = u8::try_from(held.messages.len()).unwrap_or(MAX_MESSAGES);
        self.live.held_count.store(count, Ordering::Relaxed);
        self.held_messages = Some(held);
        Some(key)
    }

    pub(super) fn cancel_held_messages(&mut self) {
        if let Some(held) = self.held_messages.take() {
            self.live.held_count.store(0, Ordering::Relaxed);
            for (message, _) in held.messages {
                self.held_notice(message.turn, HeldDisposition::Cancelled);
            }
        }
    }

    fn held_notice(&mut self, turn: TurnId, disposition: HeldDisposition) {
        self.emitter.emit(EventKind::Notice {
            notice: disposition.notice(turn),
        });
    }

    pub(super) fn held_refusal_reason(
        &self,
        turn: TurnId,
        code: ErrorCode,
    ) -> Option<&'static str> {
        let (message, _) = self.held_messages.as_ref()?.messages.front()?;
        (message.turn == turn).then(|| refusal_reason(code))
    }
}

pub(super) async fn wait_for_held_slot(held: &mut Option<Box<HeldMessages>>) {
    if let Some(held) = held
        && let Some(wake) = &mut held.wait
    {
        let _ = wake.changed().await;
        held.wait = None;
        held.ready = true;
    } else {
        std::future::pending::<()>().await;
    }
}

impl Env {
    fn resume_held_messages(
        self: &Arc<Self>,
        id: SessionId,
        transfer: Arc<HeldTransfer>,
        mut admission: Option<HeldContinuation>,
        parked: bool,
    ) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                let Some(message) = transfer
                    .queue
                    .lock()
                    .as_ref()
                    .and_then(|queue| queue.messages.front())
                    .map(|(message, _)| message.clone())
                else {
                    break;
                };
                let result = self
                    .start_held_cold(id, &transfer, &message, admission.as_ref(), parked)
                    .await;
                let pending = transfer.queue.lock().is_some();
                if (pending || result.as_ref().is_err_and(|error| error.not_sent))
                    && let Some(admission) = admission.take()
                {
                    admission.refused().await;
                }
                if !pending {
                    break;
                }
                let code = result.err().map_or(ErrorCode::Conflict, |error| error.code);
                let notice = if transfer.cancel.is_cancelled() {
                    HeldDisposition::Cancelled
                } else {
                    HeldDisposition::Refused(code)
                };
                {
                    let mut queue = transfer.queue.lock();
                    let Some(queue) = queue.as_mut() else { break };
                    if let Some((_, bytes)) = queue.messages.pop_front() {
                        queue.bytes -= bytes;
                    }
                }
                if let Err(error) = self.post_notice(id, notice.notice(message.turn)).await {
                    tracing::warn!(session = %id, turn = %message.turn, ?error, "could not publish held message disposition");
                }
            }
            let mut opens = self.held_opens.lock();
            if opens
                .get(&id)
                .is_some_and(|current| Arc::ptr_eq(current, &transfer))
            {
                opens.remove(&id);
            }
        })
    }

    async fn start_held_cold(
        self: &Arc<Self>,
        id: SessionId,
        transfer: &Arc<HeldTransfer>,
        message: &HeldMessage,
        admission: Option<&HeldContinuation>,
        parked: bool,
    ) -> Result<TurnId, ServiceError> {
        if !parked || transfer.cancel.is_cancelled() {
            return Err(ServiceError::conflict("the session cannot reopen").not_sent());
        }
        self.check_open().map_err(ServiceError::not_sent)?;
        let person = message.provenance == Provenance::Human;
        if !person {
            self.source_uses
                .check_priority(id)
                .map_err(ServiceError::not_sent)?;
        }
        if let Some(guard) = &message.guard {
            guard().await.map_err(ServiceError::not_sent)?;
        }
        if admission.is_none()
            && self
                .hooks()
                .is_some_and(|hooks| hooks.in_delegation_run(id))
        {
            return Err(ServiceError::conflict("the delegate has no slot").not_sent());
        }
        let claim = self
            .claim(id)
            .map_err(|_| ServiceError::conflict("the session is not parked").not_sent())?;
        let wait = Wait::Until(tokio::time::Instant::now() + Duration::from_secs(30));
        self.resume_and_start(
            claim,
            id,
            message.input.clone(),
            message.provenance.clone(),
            OpenRequest::new(&wait, transfer.cancel.token(), message.origin),
            (
                Some(&message.options),
                TurnPlan {
                    held_transfer: Some(Arc::clone(transfer)),
                    guard: message.guard.clone(),
                    turn: Some(message.turn),
                    dispatch_fence: admission.map(|admission| admission.fence.clone()),
                    explicit: true,
                    interactive_person: person,
                    ..TurnPlan::default()
                },
            ),
        )
        .await
    }
}

struct ByteLimit<'a>(&'a mut usize);

impl std::io::Write for ByteLimit<'_> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        *self.0 = self
            .0
            .checked_sub(buffer.len())
            .ok_or(std::io::ErrorKind::WriteZero)?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
