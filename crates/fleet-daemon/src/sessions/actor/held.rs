use std::collections::VecDeque;
use std::sync::atomic::Ordering;

use fleet_core::TurnId;
use fleet_core::event::{EventKind, Notice, Provenance, Severity, TurnInput};
use fleet_core::model::SessionState;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::SendOptions;
use tokio_util::sync::CancellationToken;

use super::super::settings::{Applied, plan};
use super::{Actor, CallError, ExplicitSteer, StartTurnOutcome, TurnAdditions};
use crate::attachments::ReferenceScope;
use crate::broker::{HeldContinuation, HeldSlot};
use crate::ctx::OpenOrigin;
use crate::error::ServiceError;
use crate::reach::SendGuard;
use crate::scheduled::UsageMark;

const MAX_MESSAGES: u8 = 8;
const MAX_BYTES: usize = 1024 * 1024;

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

pub(super) struct HeldDispatch {
    pub(super) turn: TurnId,
    pub(super) started: bool,
    bytes: usize,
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
            self.hold_message(
                HeldMessage {
                    turn,
                    input,
                    provenance: provenance.clone(),
                    guard,
                    origin: explicit.origin,
                    options: SendOptions::default(),
                    usage,
                },
                true,
            )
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

    pub(super) async fn hold_message(
        &mut self,
        message: HeldMessage,
        steer: bool,
    ) -> Result<(), CallError> {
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
        let (wanted, handoff) = {
            let row = self.live.row.lock();
            let handoff = super::super::handoff::may_hand_off(
                &message.provenance,
                message.options.if_state.is_some(),
                false,
                false,
            ) && row
                .handoff
                .as_ref()
                .is_some_and(|state| state.pending.is_some());
            (Applied::wanted(&row), handoff)
        };
        let applied = self.live.settings.lock().clone();
        let receiver_may_change = handoff
            || wanted.mode != applied.mode
            || wanted.speed != applied.speed
            || self.live.plugins.desired.load(Ordering::Acquire)
                != self.live.plugins.applied.load(Ordering::Acquire)
            || self.live.process_held_below_floor()
            || self.full_access_restart
                && wanted.mode == fleet_core::model::PermissionMode::FullAccess
            || !self.held_settings_in_place(&plan(&wanted, &applied));
        if receiver_may_change {
            return Err(if steer {
                ServiceError::unsupported("harness cannot steer a running turn")
                    .with_unsupported_feature("steer_mid_turn")
                    .not_sent()
                    .into()
            } else {
                CallError::Busy(self.busy_send())
            });
        }
        let delegate = self.live.row.lock().parent.is_some();
        if delegate && message.provenance != Provenance::Human {
            crate::broker::check_held_caller(
                false,
                self.env
                    .hooks()
                    .is_some_and(|hooks| hooks.in_delegation_run(self.id)),
            )?;
        }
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
        let (person, guard, generation) = (
            message.provenance == Provenance::Human,
            message.guard.clone(),
            held.generation,
        );
        held.ready = false;
        let admission = match self
            .admit_held_message(person, guard.as_ref(), generation)
            .await
        {
            Ok(HeldSlot::Wait(generation, wake)) => {
                if let Some(held) = &mut self.held_messages {
                    held.generation = Some(generation);
                    held.wait = Some(wake);
                }
                return;
            }
            Ok(HeldSlot::Ready(admission)) => Ok(admission),
            Err(error) => Err(error),
        };
        let Some((message, bytes)) = self
            .held_messages
            .as_mut()
            .and_then(|held| held.messages.pop_front())
        else {
            if let Ok(Some(admission)) = admission {
                admission.refused().await;
            }
            return;
        };
        self.live.held_count.fetch_sub(1, Ordering::Relaxed);
        self.held_dispatch = Some(HeldDispatch {
            turn: message.turn,
            started: false,
            bytes,
        });
        let usage = message.usage;
        let result = match admission {
            Ok(admission) => self.dispatch_held_message(message, admission).await,
            Err(error) => Err(error),
        };
        self.finish_held_message(usage, result).await;
    }

    async fn finish_held_message(&mut self, usage: UsageMark, result: Result<(), ServiceError>) {
        let Some(HeldDispatch { turn, bytes, .. }) = self.held_dispatch.take() else {
            return;
        };
        let disposition = match result {
            Ok(()) => HeldDisposition::Delivered,
            Err(ref error) if error.not_sent => HeldDisposition::Refused(error.code),
            Err(_) => HeldDisposition::Unknown,
        };
        if let Some(held) = &mut self.held_messages {
            held.generation = None;
            held.bytes -= bytes;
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

    async fn admit_held_message(
        &mut self,
        person: bool,
        guard: Option<&SendGuard>,
        generation: Option<fleet_store::broker_delivery::GenerationId>,
    ) -> Result<HeldSlot, ServiceError> {
        self.env.check_open().map_err(ServiceError::not_sent)?;
        if !person {
            self.env
                .source_uses
                .check_priority(self.id)
                .map_err(ServiceError::not_sent)?;
        }
        if let Some(guard) = guard {
            guard().await.map_err(ServiceError::not_sent)?;
        }
        let delegate = self.live.row.lock().parent.is_some();
        if delegate && let Some(hooks) = self.env.hooks() {
            return hooks
                .admit_held_continuation(self.id, person, generation)
                .await;
        }
        Ok(HeldSlot::Ready(None))
    }

    async fn dispatch_held_message(
        &mut self,
        message: HeldMessage,
        admission: Option<HeldContinuation>,
    ) -> Result<(), ServiceError> {
        let HeldMessage {
            turn,
            input,
            provenance,
            guard,
            origin,
            options,
            usage: _,
        } = message;
        let person = provenance == Provenance::Human;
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
                Ok(())
            }
            Ok(StartTurnOutcome::Handoff(_)) => {
                Err(CallError::Reopen.into_service(self.id).not_sent())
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
        (self.held_dispatch.as_ref()?.turn == turn).then(|| refusal_reason(code))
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
