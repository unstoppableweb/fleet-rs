use std::collections::VecDeque;
use std::io::{Result as IoResult, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fleet_core::event::{Item, ItemBody, Notice, Provenance, Severity, TurnInput};
use fleet_core::session_credential::cut_end;
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_protocol::request::SendOptions;
use tokio_util::sync::CancellationToken;

use super::{Actor, CallError, TurnAdditions, UnsentCause};
use crate::ctx::{HoldPolicy, OpenOrigin};
use crate::reach::SendGuard;
use crate::sessions::settings::Applied;

const BYTES: u64 = 1024 * 1024;
const COUNT: u64 = 64;
const ONE_ENTRY: u64 = 1 << 32;

/// What the notice of a lost message says of its text.
pub(super) enum HeldText {
    /// The session that sent it hears its first words.
    Agent(SessionId, String),
    /// A person gets the whole text back in this chat, which does not have it.
    Person(String),
    /// The chat has the message, so its first words are enough.
    InChat(String),
}

fn first_words(text: &str) -> String {
    text[..cut_end(text, 80)].to_owned()
}

#[derive(Default)]
struct EncodedBytes(u64);

impl Write for EncodedBytes {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        self.0 += buf.len() as u64;
        if self.0 > BYTES {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

struct Reservation(Arc<AtomicU64>, u64);

impl Reservation {
    fn reserve(pool: &Arc<AtomicU64>, bytes: u64, max_count: u64, max_bytes: u64) -> Option<Self> {
        let charge = ONE_ENTRY + bytes;
        pool.try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            (used / ONE_ENTRY < max_count && used % ONE_ENTRY + bytes <= max_bytes)
                .then_some(used + charge)
        })
        .ok()?;
        Some(Self(Arc::clone(pool), charge))
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

pub(super) struct Charge {
    _total: Reservation,
    _non_person: Option<Reservation>,
}

impl Charge {
    fn reserve(env: &super::Env, input: &TurnInput, interactive_person: bool) -> Option<Self> {
        let mut bytes = EncodedBytes::default();
        serde_json::to_writer(&mut bytes, input).ok()?;
        let non_person = if interactive_person {
            None
        } else {
            Some(Reservation::reserve(
                &env.non_person_held_input_pool,
                bytes.0,
                COUNT / 2,
                BYTES / 2,
            )?)
        };
        Some(Self {
            _total: Reservation::reserve(&env.held_input_pool, bytes.0, COUNT, BYTES)?,
            _non_person: non_person,
        })
    }
}

pub(super) struct Sender {
    pub(super) provenance: Provenance,
    pub(super) guard: Option<SendGuard>,
    pub(super) interactive_person: bool,
    pub(super) origin: OpenOrigin,
}

struct Entry {
    turn: TurnId,
    sender: Sender,
    input: TurnInput,
    options: SendOptions,
    charge: Charge,
    applied: Applied,
}

pub(super) struct Queue {
    predecessor: TurnId,
    completed: Option<bool>,
    entries: VecDeque<Entry>,
}

impl Queue {
    pub(super) fn waits_for(&self, turn: TurnId) -> bool {
        self.predecessor == turn && self.completed.is_none()
    }
}

impl Actor {
    pub(super) fn hold_input(
        &mut self,
        turn: TurnId,
        mut input: TurnInput,
        options: &SendOptions,
        sender: Sender,
    ) -> bool {
        if let Some(settings) = self.live.handle.held_settings() {
            input.meta.set_held_settings(settings);
        }
        let applied = self.live.settings.lock().clone();
        let Some(predecessor) = self.hold_predecessor(&input) else {
            return false;
        };
        let Some(charge) = Charge::reserve(&self.env, &input, sender.interactive_person) else {
            return false;
        };
        let text = crate::broker::whole_text(&input);
        let text = match sender.provenance {
            Provenance::Agent { from } if from != self.id => {
                HeldText::Agent(from, first_words(&text))
            }
            _ => HeldText::Person(text),
        };
        self.held_text.insert(turn, text);
        self.held_input
            .get_or_insert_with(|| {
                Box::new(Queue {
                    predecessor,
                    completed: None,
                    entries: VecDeque::new(),
                })
            })
            .entries
            .push_back(Entry {
                turn,
                sender,
                input,
                options: options.clone(),
                charge,
                applied,
            });
        true
    }

    /// The chat shows the message of `turn` now: a notice does not repeat the whole text.
    pub(super) fn held_input_in_chat(&mut self, turn: TurnId) {
        if let Some(held) = self.held_text.get_mut(&turn)
            && let HeldText::Person(text) = held
        {
            *held = HeldText::InChat(first_words(text));
        }
    }

    pub(super) fn note_held_input_end(&mut self, turn: TurnId, completed: bool) {
        if let Some(queue) = &mut self.held_input
            && queue.waits_for(turn)
        {
            queue.completed.get_or_insert(completed);
        }
    }

    pub(super) fn held_input_end(&self) -> Option<bool> {
        self.held_input.as_ref()?.completed
    }

    pub(super) async fn start_held_input(&mut self, completed: bool) {
        if !completed || self.is_busy() || !self.can_receive_held_input(false) {
            self.finish_held_input(false, None).await;
            return;
        }
        let Some(mut queue) = self.held_input.take() else {
            return;
        };
        let Some(entry) = queue.entries.pop_front() else {
            return;
        };
        let turn = entry.turn;
        let sender = entry.sender;
        queue.predecessor = turn;
        queue.completed = None;
        self.held_input = (!queue.entries.is_empty()).then_some(queue);
        self.held_start = Some((entry.charge, entry.applied));
        let usage = self.env.usage_mark(self.id);
        let result = self
            .send_turn(
                turn,
                entry.input,
                sender.provenance,
                Some(&entry.options),
                (
                    None,
                    None,
                    false,
                    false,
                    sender.interactive_person,
                    false,
                    sender.origin,
                ),
                (
                    sender.guard,
                    TurnAdditions::default(),
                    CancellationToken::new(),
                    HoldPolicy::Never,
                ),
            )
            .await;
        if self.held_start.take().is_some() {
            if let Err(CallError::Rejected(error)) = result
                && error.unsent_cause == Some(UnsentCause::HeldSenderRefused)
            {
                self.held_input_notice(
                    turn,
                    "held_turn_not_sent",
                    "The message was not sent. Sender permission changed.",
                )
                .await;
                self.flush_items().await;
                self.note_held_input_end(turn, true);
            } else {
                self.finish_held_input(false, Some(turn)).await;
            }
        } else if result.is_ok() || self.accepted_start == Some((turn, true)) {
            self.env.supersede_usage_resume(self.id, usage).await;
        } else {
            self.finish_held_input(false, None).await;
        }
    }

    pub(super) async fn finish_held_input(&mut self, canceled: bool, first: Option<TurnId>) {
        let queue = self.held_input.take();
        if queue.is_none() && first.is_none() {
            return;
        }
        let rest = queue.into_iter().flat_map(|queue| queue.entries);
        let message = if canceled {
            "The message was not sent. Fleet canceled it before the next turn started."
        } else {
            "The next turn did not start. Fleet did not send the message."
        };
        for turn in first.into_iter().chain(rest.map(|entry| entry.turn)) {
            self.held_input_notice(turn, "held_turn_not_sent", message)
                .await;
        }
        self.flush_items().await;
    }

    /// Also tells the session that sent the message, one time. The text of a person goes only
    /// into this item: `post_notice` would give it to the agent of this chat.
    pub(super) async fn held_input_notice(&mut self, turn: TurnId, code: &str, message: &str) {
        let mut message = message.to_owned();
        match self.held_text.remove(&turn) {
            Some(HeldText::Agent(from, words)) => {
                let next = crate::scheduled::NEXT_STEP[usize::from(code == "delivery_unknown")];
                let end = format!("{message} {next}");
                let told = format!("Message to {}, turn {turn} ({words}): {end}", self.id);
                let notice = super::super::plugins::notice(Severity::Warning, code, told);
                let env = Arc::clone(&self.env);
                tokio::spawn(async move { env.post_notice(from, notice).await });
            }
            Some(HeldText::Person(text)) => message = format!("{message}\n\n{text}"),
            Some(HeldText::InChat(words)) => message = format!("{message} It begins: {words}"),
            None => {}
        }
        self.on_item(Item {
            id: ItemId::from_uuid(turn.as_uuid()),
            turn: Some(turn),
            body: ItemBody::Notice(Notice {
                severity: Severity::Warning,
                code: code.into(),
                message,
                limit: None,
                compaction: None,
            }),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        })
        .await;
    }
}
