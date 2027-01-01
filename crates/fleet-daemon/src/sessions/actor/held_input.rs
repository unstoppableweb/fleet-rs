use std::collections::VecDeque;
use std::io::{Result as IoResult, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fleet_core::event::{ContentBlock, Item, ItemBody, Notice, Provenance, Severity, TurnInput};
use fleet_core::model::HarnessKind;
use fleet_core::session_credential::cut_end;
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_protocol::request::SendOptions;
use tokio_util::sync::CancellationToken;

use super::{Actor, CallError, TurnAdditions, UnsentCause};
use crate::broker::{lost_text, whole_text};
use crate::ctx::{HoldPolicy, OpenOrigin};
use crate::reach::SendGuard;
use crate::sessions::settings::Applied;

const BYTES: u64 = 1024 * 1024;
const COUNT: u64 = 64;
const ONE_ENTRY: u64 = 1 << 32;
/// Most steers of a session that wait for the word of the harness.
const OPEN_STEERS: usize = 64;

/// For the person and for the agent. It does not say that the agent did not get the report.
const REPORT_LOST: &str = "A report of a delegate in this turn may not have arrived. Fleet does not give it again. Look at your delegates: fleet_delegates, fleet_delegate_output.";

/// What the notice of a lost message says of its text.
pub(super) enum HeldText {
    /// The session that sent it hears its first words.
    Agent(SessionId, String),
    /// This chat does not have it, so it gets the whole text back, and the number of files.
    /// After its dispatch, a held one has its charge here.
    Whole(String, usize, Option<Charge>),
    /// The chat has the message, so its first words are enough.
    InChat(String),
}

fn first_words(text: &str) -> String {
    text[..cut_end(text, 80)].to_owned()
}

impl HeldText {
    fn of(input: &TurnInput, from: &Provenance, chat: SessionId) -> Self {
        let text = whole_text(input);
        let added = |block: &&ContentBlock| block.as_attachment().is_some();
        match *from {
            Provenance::Agent { from } if from != chat => Self::Agent(from, first_words(&text)),
            _ => Self::Whole(text, input.content.iter().filter(added).count(), None),
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            Self::Whole(text, ..) => text.len() as u64,
            _ => 0,
        }
    }

    /// The chat shows the message now: a notice does not repeat the whole text.
    fn shown(&mut self) {
        if let Self::Whole(text, ..) = self {
            *self = Self::InChat(first_words(text));
        }
    }
}

/// A steer that the harness did not take or refuse yet.
pub(super) struct OpenSteer {
    pub(super) echo: ItemId,
    /// A fork copies the notice only with this turn.
    turn: Option<TurnId>,
    text: HeldText,
    /// Its sender read "sent": from here a loss needs a notice.
    answered: bool,
    /// Lost before that answer; `true`: it may have arrived.
    lost: Option<bool>,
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
        let text = HeldText::of(&input, &sender.provenance, self.id);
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

    /// Keeps the text of a start that nobody holds, until the chat shows it or its turn ends.
    pub(super) fn keep_start(&mut self, turn: TurnId, from: &Provenance, input: &TurnInput) {
        let text = HeldText::of(input, from, self.id);
        let acp = self.live.row.lock().harness.kind == HarnessKind::Acp;
        if acp && !matches!(text, HeldText::Agent(..)) {
            return; // Its chat shows the text of a person, also when the prompt fails.
        }
        // The start of a plan has only words of Fleet, and a notice of its own.
        if !matches!(&text, HeldText::Whole(text, 0, _) if text.is_empty()) {
            self.held_text.insert(turn, text);
        }
    }

    /// The turn or the session ended: tells the text of the start, unless the harness took it.
    pub(super) async fn settle_start(&mut self, turn: TurnId) {
        let accepted = self.accepted_start.take_if(|(id, _)| *id == turn);
        if let Some(tell) = self.riders.take_if(|_| accepted.is_some()) {
            match self.live.handle.start_verdict(turn) {
                super::StartVerdict::Taken => {}
                verdict => tell(verdict == super::StartVerdict::Unknown),
            }
        }
        if accepted.is_some_and(|(_, held)| held || self.held_text.contains_key(&turn)) {
            Box::pin(self.settle_held_start(turn)).await;
        }
        let verdict = self.live.handle.start_verdict(turn);
        // ACP proves no start, so there only a refusal counts. `refused_input`: an early refusal.
        let acp = self.live.row.lock().harness.kind == HarnessKind::Acp;
        let unknown = accepted.is_some() && verdict == super::StartVerdict::Unknown && !acp;
        let refused = accepted.is_some() && verdict == super::StartVerdict::Refused;
        let refused = refused || self.refused_input.is_some();
        // After an early refusal the record says `failed`, and the schedule tells the writer. The end
        // of the turn can come before the yes: then the writer stays for the next look.
        let late = unknown || refused && accepted.is_some();
        let writer = self.writer.take_if(|_| late);
        if let Some(((to, what), hooks)) = writer.zip(self.env.hooks()) {
            let end = ["may not have arrived", "was refused by the agent"][usize::from(refused)];
            let next = crate::scheduled::SCHEDULED_NEXT_STEP;
            let line = format!("{what} {end}. Fleet recorded this send as `sent`. {next}");
            hooks.leave_line((to, "scheduled_send_failed"), line);
        }
        if refused || unknown {
            Box::pin(self.tell_unheard(turn, refused)).await;
        } else if accepted.is_some() || verdict == super::StartVerdict::Taken {
            self.unheard = None;
        }
    }

    /// The agent did not take the start of `turn`: tells what was in front of its text, one time.
    pub(super) async fn tell_unheard(&mut self, turn: TurnId, refused: bool) {
        if self.unheard.take().is_some_and(|back| back(refused)) {
            if let Some(hooks) = self.env.hooks() {
                hooks.told(self.id, REPORT_LOST.into(), true);
            }
            let item = (ItemId::new(), Some(turn), ItemId::new());
            Box::pin(self.tell_lost(item, None, "delivery_unknown", REPORT_LOST)).await;
            // After the exit of the agent nothing else writes it.
            self.flush_items().await;
        }
    }

    /// The start of `turn` went out. The copy of a whole text keeps the charge of its message.
    pub(super) fn keep_charge(&mut self, turn: TurnId, charge: Option<Charge>) {
        if let Some(HeldText::Whole(.., kept)) = self.held_text.get_mut(&turn) {
            *kept = charge;
        }
    }

    /// The chat shows the user message `item` now.
    pub(super) fn message_in_chat(&mut self, item: &Item) {
        let prompt = item.turn.filter(|_| self.prompt_marks.is_prompt(item));
        let steer = self.open_steers.iter_mut().find(|s| s.echo == item.id);
        if let Some(text) = prompt.and_then(|turn| self.held_text.get_mut(&turn)) {
            text.shown();
        } else if let Some(steer) = steer {
            steer.text.shown();
            steer.turn = item.turn.or(steer.turn);
        }
    }

    /// Before the harness gets the steer, so that no word on it comes too early. The oldest go
    /// for it: over the number, or those with a whole text over `BYTES` together.
    pub(super) async fn open_steer(
        &mut self,
        (echo, turn): (ItemId, Option<TurnId>),
        from: &Provenance,
        input: &TurnInput,
    ) {
        if matches!(from, Provenance::DelegateNotice { .. }) {
            return; // The broker gives a report again itself.
        }
        let text = HeldText::of(input, from, self.id);
        loop {
            let bytes = |steers: &[OpenSteer]| steers.iter().map(|s| s.text.bytes()).sum::<u64>();
            let full = self.open_steers.len() >= OPEN_STEERS;
            let over = bytes(&self.open_steers) + text.bytes() > BYTES;
            let goes = |s: &&OpenSteer| s.answered && (full || over && s.text.bytes() > 0);
            let Some(oldest) = self.open_steers.iter().find(goes) else {
                break;
            };
            self.lose_steers(true, Some(oldest.echo)).await;
        }
        self.open_steers.push(OpenSteer {
            echo,
            turn,
            text,
            answered: false,
            lost: None,
        });
    }

    /// The sender of the steer has its answer. After a refusal it needs no notice.
    pub(super) async fn answer_steer(&mut self, echo: ItemId, sent: bool) {
        self.open_steers.retain(|steer| sent || steer.echo != echo);
        let steer = self.open_steers.iter_mut().find(|s| s.echo == echo);
        let lost = steer.and_then(|steer| {
            steer.answered = true;
            steer.lost
        });
        if let Some(may_have) = lost {
            self.lose_steers(may_have, Some(echo)).await;
            self.flush_items().await;
        }
    }

    /// The one place that tells the loss of a steer, or of all. Nothing here sends one again.
    pub(super) async fn lose_steers(&mut self, may_have: bool, echo: Option<ItemId>) {
        let (code, said) = [
            ("steer_dropped", "Not delivered: the agent did not take it."),
            ("delivery_unknown", super::HELD_UNKNOWN),
        ][usize::from(may_have)];
        for mut steer in std::mem::take(&mut self.open_steers) {
            let lost = echo.is_none_or(|echo| echo == steer.echo);
            if lost && steer.answered {
                let item = (ItemId::new(), steer.turn, steer.echo);
                Box::pin(self.tell_lost(item, Some(steer.text), code, said)).await;
                continue;
            }
            steer.lost = steer.lost.or(lost.then_some(may_have));
            self.open_steers.push(steer);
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
        let text = self.held_text.remove(&turn);
        let id = ItemId::from_uuid(turn.as_uuid());
        let item = (id, Some(turn), id);
        self.tell_lost(item, text, code, message).await;
    }

    /// The notice has the sender of the lost message `sent`: Focus Mode shows a loss of the person's
    /// own message, and no other.
    async fn tell_lost(
        &mut self,
        (id, turn, sent): (ItemId, Option<TurnId>, ItemId),
        text: Option<HeldText>,
        code: &str,
        message: &str,
    ) {
        let mut message = message.to_owned();
        match text {
            Some(HeldText::Agent(from, words)) => {
                let may_have = usize::from(code == "delivery_unknown");
                // The session of a sender keeps and reads only these two.
                let code = ["held_turn_not_sent", "delivery_unknown"][may_have];
                let end = format!("{message} {}", crate::scheduled::NEXT_STEP[may_have]);
                let on = turn.map_or_else(String::new, |turn| format!(", turn {turn}"));
                let told = format!("Message to {}{on} ({words}): {end}", self.id);
                let notice = super::super::plugins::notice(Severity::Warning, code, told);
                let env = Arc::clone(&self.env);
                match env.hooks() {
                    Some(hooks) => hooks.leave_line((from, code), notice.message),
                    None => _ = tokio::spawn(async move { env.post_notice(from, notice).await }),
                }
            }
            Some(HeldText::Whole(text, files, _)) => {
                message = format!("{message}\n{}", lost_text(&text, files));
            }
            Some(HeldText::InChat(words)) => message = format!("{message} It begins: {words}"),
            None => {}
        }
        self.on_item(Item {
            id,
            turn,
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
            source: self.source_of_echo(sent),
            hosted_message_id: None,
        })
        .await;
    }
}
