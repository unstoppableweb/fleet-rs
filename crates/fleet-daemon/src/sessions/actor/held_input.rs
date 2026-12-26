use std::collections::VecDeque;
use std::io::{Result as IoResult, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fleet_core::event::{Item, ItemBody, Notice, Provenance, Severity, TurnInput};
use fleet_core::{ItemId, TurnId};
use fleet_protocol::request::SendOptions;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Actor, CallError, TurnAdditions, UnsentCause};
use crate::ctx::{HoldPolicy, OpenOrigin};
use crate::reach::SendGuard;
use crate::sessions::settings::Applied;

const BYTES: u64 = 1024 * 1024;
const COUNT: u64 = 64;
const ONE_ENTRY: u64 = 1 << 32;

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

#[derive(Clone)]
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
    steer: bool,
}

pub(super) struct Queue {
    predecessor: TurnId,
    completed: Option<bool>,
    /// The agent refused the first message as busy: not again before this.
    retry: Option<Instant>,
    entries: VecDeque<Entry>,
}

/// How long a new turn waits for an agent that does not run its last steers.
const STEERS_WAIT: Duration = Duration::from_secs(10);

impl Queue {
    /// `System` names no one caller, so it keeps no order.
    pub(super) fn has_steer_from(&self, sender: &Provenance) -> bool {
        let mut steers = self.entries.iter().filter(|entry| entry.steer);
        *sender != Provenance::System && steers.any(|entry| entry.sender.provenance == *sender)
    }

    pub(super) fn predecessor(&self) -> TurnId {
        self.predecessor
    }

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
        steer: bool,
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
        self.held_input
            .get_or_insert_with(|| {
                Box::new(Queue {
                    predecessor,
                    completed: None,
                    retry: None,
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
                steer,
            });
        true
    }

    pub(super) fn note_held_input_end(&mut self, turn: TurnId, completed: bool) {
        self.last_end = Some(Instant::now());
        if let Some(queue) = &mut self.held_input
            && queue.waits_for(turn)
        {
            queue.completed.get_or_insert(completed);
        }
    }

    /// The agent ran its last steers as a turn of its own before the queue
    /// could start: the queue waits for the end of that turn.
    pub(super) fn note_held_input_start(&mut self, turn: TurnId) {
        if let Some(queue) = &mut self.held_input
            && queue.completed == Some(true)
        {
            queue.predecessor = turn;
            queue.completed = None;
        }
    }

    /// The turn is over, but the agent still has steers and runs them next.
    pub(super) fn held_input_waits(&self) -> bool {
        let retry = |queue: &Queue| queue.retry > Some(Instant::now());
        let retry = self.held_input.as_deref().is_some_and(retry);
        self.held_input_end() == Some(true)
            && (self.has_last_steers() || self.provider_turn.is_some() || retry)
    }

    fn has_last_steers(&self) -> bool {
        self.last_end.is_some_and(|end| end.elapsed() < STEERS_WAIT)
            && self.live.handle.has_waiting_steers()
    }

    /// The agent runs its last steers first, as a turn of its own. The end of
    /// that turn would end a turn started now, so a new start waits.
    pub(super) fn starts_wait(&self) -> bool {
        let open = !self.finished && self.closing.is_none() && !self.env.is_closing();
        self.has_last_steers() && self.held_input.is_none() && !self.is_busy() && open
    }

    /// A stop or an interrupt does not wait behind these starts.
    pub(super) fn refuse_waiting_starts(&mut self) {
        for start in std::mem::take(&mut self.waiting_starts) {
            let error = self.busy_send().unsent(UnsentCause::Busy);
            let _ = start.reply.send(Err(error.into()));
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
        let sender = entry.sender.clone();
        self.held_sender = Some(sender.provenance.clone());
        queue.predecessor = turn;
        queue.completed = None;
        self.held_input = (!queue.entries.is_empty()).then_some(queue);
        self.held_start = Some((entry.charge, entry.applied));
        let usage = self.env.usage_mark(self.id);
        let result = self
            .send_turn(
                turn,
                entry.input.clone(),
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
        if let Some((charge, applied)) = self.held_start.take() {
            if std::mem::take(&mut self.held_back) && !matches!(result, Err(CallError::Rejected(_)))
            {
                let rest = self.held_input.take();
                let mut entries = rest.map_or_else(VecDeque::new, |queue| queue.entries);
                entries.push_front(Entry {
                    charge,
                    applied,
                    ..entry
                });
                self.held_input = Some(Box::new(Queue {
                    predecessor: self.provider_turn.unwrap_or(turn),
                    completed: Some(true),
                    retry: Some(Instant::now() + super::HELD_CHECK_EVERY),
                    entries,
                }));
            } else if let Err(CallError::Rejected(error)) = result
                && error.unsent_cause == Some(UnsentCause::HeldSenderRefused)
            {
                self.held_input_notice(turn, "held_turn_not_sent", "Sender permission changed.")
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
        let rest = rest.map(|entry| (entry.turn, Some(entry.sender.provenance)));
        let first = first.map(|turn| (turn, self.held_sender.take()));
        let message = if canceled {
            "Fleet canceled the message before the next turn started."
        } else {
            "The next turn did not start. Fleet did not send the message."
        };
        for (turn, sender) in first.into_iter().chain(rest) {
            self.held_sender = sender;
            self.held_input_notice(turn, "held_turn_not_sent", message)
                .await;
        }
        self.flush_items().await;
    }

    /// Also tells the session that sent the message (`held_sender`).
    pub(super) async fn held_input_notice(&mut self, turn: TurnId, code: &str, message: &str) {
        if let Some(Provenance::Agent { from }) = self.held_sender.take() {
            let told = format!("Message to {} (turn {turn}): {message}", self.id);
            let notice = super::super::plugins::notice(Severity::Warning, code, told);
            let env = Arc::clone(&self.env);
            tokio::spawn(async move { env.post_notice(from, notice).await });
        }
        self.on_item(Item {
            id: ItemId::from_uuid(turn.as_uuid()),
            turn: Some(turn),
            body: ItemBody::Notice(Notice {
                severity: Severity::Warning,
                code: code.into(),
                message: message.into(),
                limit: None,
                compaction: None,
            }),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
        })
        .await;
    }
}
