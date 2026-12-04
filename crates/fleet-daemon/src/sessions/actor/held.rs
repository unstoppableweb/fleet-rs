use std::collections::VecDeque;
use std::sync::atomic::Ordering;

use fleet_core::TurnId;
use fleet_core::event::{EventKind, Notice, Provenance, Severity, TurnInput};
use fleet_core::model::SessionState;
use fleet_protocol::request::SendOptions;
use tokio_util::sync::CancellationToken;

use super::{Actor, CallError, ExplicitSteer, StartTurnOutcome, TurnAdditions};
use crate::attachments::ReferenceScope;
use crate::ctx::OpenOrigin;
use crate::error::ServiceError;
use crate::reach::SendGuard;

const MAX_MESSAGES: u8 = 8;
const MAX_BYTES: usize = 1024 * 1024;

pub(super) struct HeldMessage {
    pub(super) turn: TurnId,
    pub(super) input: TurnInput,
    pub(super) provenance: Provenance,
    pub(super) guard: Option<SendGuard>,
    pub(super) origin: OpenOrigin,
}

#[derive(Default)]
pub(super) struct HeldMessages {
    messages: VecDeque<(HeldMessage, usize)>,
    bytes: usize,
    ready: bool,
    blocked: bool,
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
        if explicit.may_hold && self.can_hold_message() {
            if let Some(guard) = &guard {
                guard().await.map_err(ServiceError::not_sent)?;
            }
            let turn = TurnId::new();
            self.hold_message(HeldMessage {
                turn,
                input,
                provenance: provenance.clone(),
                guard,
                origin: explicit.origin,
            })?;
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

    pub(super) fn hold_message(&mut self, message: HeldMessage) -> Result<(), CallError> {
        if self.live.row.lock().hidden {
            return Err(super::super::tabs::hidden_conflict(self.id)
                .not_sent()
                .into());
        }
        if self
            .owned_turn
            .as_ref()
            .is_some_and(|owner| owner.submission_unknown)
            || self.held_messages.as_ref().is_some_and(|held| held.blocked)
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
        held.messages.push_back((message, bytes));
        self.live.held_count.store(count + 1, Ordering::Relaxed);
        self.held_notice(Severity::Info, "message_held", "Queued for next turn");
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
            && self
                .held_messages
                .as_ref()
                .is_some_and(|held| held.ready && !held.blocked && !held.messages.is_empty())
    }

    pub(super) async fn start_held_message(&mut self) {
        let Some(held) = &mut self.held_messages else {
            return;
        };
        let Some((message, bytes)) = held.messages.pop_front() else {
            return;
        };
        held.bytes -= bytes;
        self.live.held_count.fetch_sub(1, Ordering::Relaxed);
        let result = self.dispatch_held_message(message).await;
        if let Some(held) = &mut self.held_messages {
            match result {
                Ok(()) => {}
                Err(ref error) if !error.not_sent => held.blocked = true,
                Err(_) => held.ready = true,
            }
            if held.messages.is_empty() && !held.blocked {
                self.held_messages = None;
            }
        }
        if let Err(error) = result {
            if error.not_sent {
                self.held_notice(
                    Severity::Warning,
                    "held_message_refused",
                    format!(
                        "Queued message did not start: {}.",
                        error.message.trim_end_matches('.')
                    ),
                );
            } else {
                self.held_notice(
                    Severity::Warning,
                    "held_message_unknown",
                    "Delivery unknown. Check the transcript before sending again.",
                );
            }
        }
    }

    async fn dispatch_held_message(&mut self, message: HeldMessage) -> Result<(), ServiceError> {
        let HeldMessage {
            turn,
            input,
            provenance,
            guard,
            origin,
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
        {
            hooks.admit_held_continuation(self.id, person).await?
        } else {
            None
        };
        if let Some(held) = &mut self.held_messages {
            held.ready = false;
        }
        let result = self
            .send_turn(
                turn,
                input,
                provenance,
                Some(&SendOptions::default()),
                (None, None, false, false, person, false, origin),
                (
                    guard,
                    TurnAdditions {
                        dispatch_fence: admission.as_ref().map(|admission| admission.fence.clone()),
                        held_dispatch: true,
                        ..TurnAdditions::default()
                    },
                    CancellationToken::new(),
                    false,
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
            Ok(StartTurnOutcome::RetryAfterUnsentEnd(error)) | Err(CallError::Busy(error)) => {
                Err(error.not_sent())
            }
            Err(CallError::Rejected(error)) => Err(error),
            Err(error) => Err(error.into_service(self.id).not_sent()),
            Ok(StartTurnOutcome::Held(_) | StartTurnOutcome::Handoff(_)) => {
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
            for _ in held.messages {
                self.held_notice(
                    Severity::Warning,
                    "held_message_cancelled",
                    "Queued message was not sent.",
                );
            }
        }
    }

    fn held_notice(&mut self, severity: Severity, code: &str, message: impl Into<String>) {
        self.emitter.emit(EventKind::Notice {
            notice: Notice {
                severity,
                code: code.into(),
                message: message.into(),
                limit: None,
                compaction: None,
            },
        });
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
