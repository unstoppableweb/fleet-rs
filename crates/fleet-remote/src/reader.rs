//! The session-detail reader: which `get_session_detail` reads the mirror
//! makes, and what a chat summary may show from them.
//!
//! A pure core: [`step`] applies one event at the time it is given and
//! returns the actions. It does no I/O, reads no clock and takes no lock; the
//! mirror runs the actions. One state lives as long as the mirror, across
//! subscription restarts, reloads and reconnects; only a new daemon
//! connection starts a new epoch. ARCHITECTURE §10b has the transition table.
//!
//! Rules:
//! - At most [`READS`] reads are in flight over all sessions, and at most 1 per
//!   session. A read holds its place until the daemon answers or its epoch
//!   ends. A read's result is applied before the next queued read starts.
//! - At most 4 reads per turn phase: the first read and [`RETRIES`].
//! - Each read of an unnamed turn counts when it starts, also when its result is discarded.
//! - A failed read for open questions is retried with the same waits as an unnamed turn.
//! - A read that is still in flight after [`READ_WATCHDOG`] ends the epoch; the
//!   mirror then reconnects and the new epoch frees every place.
//! - A question entry is served only from a read whose row generation and view
//!   are current, and it is cleared when its question closes or a reload starts.
//!   No prompt text, label or question id is sent.
//! - A result from an old view or epoch is discarded.
//! - A read that ends while a reload runs is discarded; the install reads again.
//! - A snapshot never starts a read. Only the events in the table do.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap, HashMap, HashSet, hash_map::Entry},
    time::Duration,
};

use fleet_core::{ItemId, SessionId, Timestamp, TurnId, WorktreeId, event::ApprovalSubject};
use fleet_protocol::response::SessionDetail;
use tokio::time::Instant;

use crate::projection;

/// Reads in flight at once over all sessions. A read holds its place until
/// the daemon answers or its epoch ends.
const READS: usize = 32;
/// A read older than this ends the connection epoch. The liveness
/// assumption: an open daemon connection always answers a read.
const READ_WATCHDOG: Duration = Duration::from_secs(60);
/// The latest a stale push that waits for a read goes out after its change.
const PUSH_WAIT: Duration = Duration::from_secs(5);
/// The waits before the next read of a turn that no read has named: with the
/// first read, at most 4 reads per turn phase.
const RETRIES: [Duration; 3] = [
    Duration::from_millis(250),
    Duration::from_secs(1),
    Duration::from_secs(3),
];

/// The row facts the reader acts on, for a visible top-level session whose
/// worktree row the mirror holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub(crate) worktree: WorktreeId,
    pub(crate) running: Option<TurnId>,
    pub(crate) last: Option<TurnId>,
    pub(crate) end: Option<(&'static str, Timestamp)>,
    pub(crate) questions: u32,
}

/// What one read found: the turns its own row names with their shown user
/// message IDs, and the request ids of open questions.
#[derive(Debug, Default)]
pub(crate) struct Found {
    running: Option<(TurnId, Option<String>)>,
    last: Option<(TurnId, Option<String>)>,
    questions: Vec<String>,
}

fn shown_message_id(item: Option<ItemId>, hosted: Option<&str>) -> Option<String> {
    let item = item?;
    Some(
        hosted
            .filter(|id| fleet_core::remote::valid_hosted_message_id(id))
            .map_or_else(|| item.to_string(), str::to_owned),
    )
}

impl Found {
    pub(crate) fn of(detail: &SessionDetail) -> Self {
        Self {
            running: projection::running(&detail.session.state).map(|turn| {
                (
                    turn,
                    shown_message_id(
                        detail.running_turn_user_item,
                        detail.running_turn_hosted_message_id.as_deref(),
                    ),
                )
            }),
            last: detail.session.last_turn.as_ref().map(|last| {
                (
                    last.turn,
                    shown_message_id(
                        detail.last_turn_user_item,
                        detail.last_turn_hosted_message_id.as_deref(),
                    ),
                )
            }),
            questions: detail
                .pending_approvals
                .iter()
                .filter(|request| {
                    matches!(
                        request.subject,
                        ApprovalSubject::Question { .. } | ApprovalSubject::Questions { .. }
                    )
                })
                .map(|request| request.id.to_string())
                .collect(),
        }
    }
}

/// Names one read in the connection epoch and view where it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ReadId {
    epoch: u64,
    view: u64,
    seq: u64,
}

pub(crate) enum Event {
    /// A session's row, applied to the served view.
    Row(SessionId, Row),
    /// The session left the view (hidden, a child, or no worktree row).
    Gone(SessionId),
    /// These worktrees left the view, with their sessions.
    WorktreesGone(Vec<WorktreeId>),
    /// A read ended: `None` when it failed.
    Done(SessionId, ReadId, Option<Found>),
    /// Timers may be due.
    Tick,
    /// A reload starts loading a new view.
    ReloadStart,
    /// A reload installed a new view with these visible sessions.
    Install(Vec<(SessionId, Row)>),
    /// A new daemon connection.
    NewEpoch,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Start this read (its place is taken).
    Read(SessionId, ReadId),
    /// A timer was set: look at [`SessionDetailState::next_timer`] again.
    Timer,
    /// Clear the cached answers and send a stale push.
    Push,
    /// End the connection epoch (the watchdog).
    EndEpoch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Item {
    Unknown,
    Known(String),
    GaveUp,
}

/// The turn the row names. `running` true is the table's `Running`, false is
/// `Ended`; no turn is `Idle`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Turn {
    id: TurnId,
    item: Item,
    tries: u8,
    running: bool,
}

#[derive(Clone, Copy, Debug)]
struct Inflight {
    read: ReadId,
    row_gen: u64,
    /// The session left the view during the read: its result is ignored.
    ignore: bool,
}

#[derive(Debug, Default)]
struct Session {
    /// `None` once the session left the view (`Gone`). Such an entry is kept
    /// only while its read is in flight.
    row: Option<Row>,
    row_gen: u64,
    turn: Option<Turn>,
    last_ended: Option<(TurnId, Item)>,
    last_end: Option<(TurnId, &'static str, Timestamp)>,
    questions: Option<(u64, Vec<String>)>,
    question_tries: u8,
    inflight: Option<Inflight>,
    again: bool,
    queued: Option<u64>,
    retry_at: Option<Instant>,
    owed: Option<Instant>,
}

impl Session {
    fn leave(&mut self) -> bool {
        let inflight = self.inflight.map(|read| Inflight {
            ignore: true,
            ..read
        });
        *self = Self {
            inflight,
            ..Self::default()
        };
        inflight.is_some()
    }

    fn unknown(&self) -> bool {
        self.turn
            .as_ref()
            .is_some_and(|turn| turn.item == Item::Unknown)
    }

    fn give_up_if_spent(&mut self) {
        if let Some(turn) = &mut self.turn
            && turn.item == Item::Unknown
            && usize::from(turn.tries) > RETRIES.len()
        {
            turn.item = Item::GaveUp;
        }
    }

    fn needs_read(&self) -> bool {
        self.row.is_some_and(|row| {
            self.again
                || self.unknown()
                || (row.questions > 0
                    && self
                        .questions
                        .as_ref()
                        .is_none_or(|(row_gen, _)| *row_gen != self.row_gen))
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Timer {
    Push,
    Retry,
    Watchdog(ReadId),
}

/// The reader's whole state: every session's detail, the read places and
/// queue, and one deadline queue for every mode.
#[derive(Debug, Default)]
pub(crate) struct SessionDetailState {
    sessions: HashMap<SessionId, Session>,
    epoch: u64,
    view: u64,
    seq: u64,
    reloading: bool,
    /// Reads in flight in this epoch: at most [`READS`].
    reads: usize,
    queue: BTreeMap<u64, SessionId>,
    queue_seq: u64,
    timers: BinaryHeap<Reverse<(Instant, SessionId, Timer)>>,
}

/// What a summary may show for one session.
pub(crate) struct Shown<'a> {
    pub(crate) questions: &'a [String],
    /// The last ended turn and its shown user message ID.
    pub(crate) last: Option<(TurnId, &'a str)>,
    pub(crate) end: Option<(&'static str, Timestamp)>,
    /// The running turn's shown user message ID.
    pub(crate) running: Option<&'a str>,
}

fn known(item: &Item) -> Option<&str> {
    match item {
        Item::Known(id) => Some(id.as_str()),
        Item::Unknown | Item::GaveUp => None,
    }
}

/// Applies one event at `now` and returns the actions to run, with at most
/// one [`Action::Push`], last.
pub(crate) fn step(state: &mut SessionDetailState, event: Event, now: Instant) -> Vec<Action> {
    let mut out = Vec::new();
    match event {
        Event::Row(id, row) => state.row(id, row, now, &mut out),
        Event::Gone(id) => {
            if let Entry::Occupied(mut entry) = state.sessions.entry(id) {
                if let Some(ticket) = entry.get().queued {
                    state.queue.remove(&ticket);
                }
                if !entry.get_mut().leave() {
                    entry.remove();
                }
            }
            out.push(Action::Push);
        }
        Event::WorktreesGone(trees) => state.gone(&HashSet::new(), &trees, &mut out),
        Event::Done(id, read, found) => state.done(id, read, found, now, &mut out),
        Event::Tick => state.tick(now, &mut out),
        Event::ReloadStart => {
            state.reloading = true;
            for session in state.sessions.values_mut() {
                session.questions = None;
            }
        }
        Event::Install(rows) => {
            state.view += 1;
            let shown: HashSet<SessionId> = rows.iter().map(|(id, _)| *id).collect();
            let left = state
                .sessions
                .keys()
                .filter(|id| !shown.contains(id))
                .copied()
                .collect();
            state.gone(&left, &[], &mut out);
            for (id, row) in rows {
                state.row(id, row, now, &mut out);
            }
            state.reloading = false;
            state.read_needed(now, &mut out);
            state.pump(now, &mut out);
        }
        Event::NewEpoch => {
            state.epoch += 1;
            state.reloading = false;
            state.reads = 0;
            state.queue.clear();
            state.sessions.retain(|_, session| session.row.is_some());
            for session in state.sessions.values_mut() {
                session.inflight = None;
                session.queued = None;
                session.again = false;
                session.give_up_if_spent();
            }
            let ids: Vec<SessionId> = state
                .sessions
                .iter()
                .filter(|(_, session)| {
                    session.unknown() || session.row.is_some_and(|row| row.questions > 0)
                })
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                state.request(id, now, &mut out);
            }
        }
    }
    if out.contains(&Action::Push) {
        out.retain(|action| *action != Action::Push);
        out.push(Action::Push);
    }
    out
}

impl SessionDetailState {
    /// When the next timer is due.
    pub(crate) fn next_timer(&self) -> Option<Instant> {
        self.timers.peek().map(|Reverse((at, ..))| *at)
    }

    /// What a summary may show for `id`. Questions only from a read that no
    /// row change overtook, in this view; a turn's group only once named.
    pub(crate) fn shown(&self, id: &SessionId) -> Shown<'_> {
        let session = self
            .sessions
            .get(id)
            .filter(|session| session.row.is_some());
        let last = session.and_then(|session| session.last_ended.as_ref());
        Shown {
            questions: session
                .and_then(|session| {
                    session
                        .questions
                        .as_ref()
                        .filter(|(row_gen, _)| *row_gen == session.row_gen)
                })
                .map_or(&[], |(_, questions)| questions.as_slice()),
            last: last.and_then(|(turn, item)| Some((*turn, known(item)?))),
            end: session.and_then(|session| {
                let (turn, outcome, at) = session.last_end?;
                (last?.0 == turn).then_some((outcome, at))
            }),
            running: session
                .and_then(|session| session.turn.as_ref())
                .filter(|turn| turn.running)
                .and_then(|turn| known(&turn.item)),
        }
    }

    fn row(&mut self, id: SessionId, row: Row, now: Instant, out: &mut Vec<Action>) {
        let session = self.sessions.entry(id).or_default();
        let was = session.row.replace(row).map_or(0, |old| old.questions);
        session.row_gen += 1;
        if let Some((last, (outcome, at))) = row.last.zip(row.end) {
            session.last_end = Some((last, outcome, at));
        }
        let mut read = false;
        // The running turn ended, or the row names an ended turn the reader
        // never saw run (a load, or a turn that ran while no one watched).
        let ended = match session.turn.as_ref() {
            Some(turn) if turn.running && row.running != Some(turn.id) => {
                if let Some(last) = row
                    .last
                    .filter(|last| row.running.is_none() && *last != turn.id)
                {
                    session
                        .last_ended
                        .as_ref()
                        .filter(|(turn, item)| *turn == last && known(item).is_some())
                        .cloned()
                        .or(Some((last, Item::Unknown)))
                } else {
                    Some((turn.id, turn.item.clone()))
                }
            }
            _ => row
                .last
                .filter(|last| {
                    row.running.is_none()
                        && session.turn.as_ref().is_none_or(|turn| turn.id != *last)
                        && session
                            .last_ended
                            .as_ref()
                            .is_none_or(|(turn, _)| *turn != *last)
                })
                .map(|last| (last, Item::Unknown)),
        };
        if let Some((turn, item)) = ended {
            // A turn not named while it ran gets its retries again: its end
            // can store the prompt.
            let item = if known(&item).is_some() {
                item
            } else {
                Item::Unknown
            };
            read |= item == Item::Unknown;
            session.last_ended = Some((turn, item.clone()));
            session.turn = Some(Turn {
                id: turn,
                item,
                tries: 0,
                running: false,
            });
            session.retry_at = None;
        }
        if let Some(turn) = row.running
            && session
                .turn
                .as_ref()
                .is_none_or(|old| !old.running || old.id != turn)
        {
            let item = session
                .last_ended
                .as_ref()
                .filter(|(ended, item)| *ended == turn && known(item).is_some())
                .map_or(Item::Unknown, |(_, item)| item.clone());
            read |= item == Item::Unknown;
            session.turn = Some(Turn {
                id: turn,
                item,
                tries: 0,
                running: true,
            });
            session.retry_at = None;
        }
        if row.questions != was || row.questions > 0 {
            session.questions = None;
            session.question_tries = 0;
            read = true;
        }
        if read {
            self.request(id, now, out);
            self.owe(id, now, out);
        } else {
            out.push(Action::Push);
        }
    }

    /// Marks sessions `Gone`: those in `ids`, and those of `trees` (one
    /// scan of the session map). Each loses its queued read and its detail;
    /// a read in flight for it is ignored when it ends.
    fn gone(&mut self, ids: &HashSet<SessionId>, trees: &[WorktreeId], out: &mut Vec<Action>) {
        let trees: HashSet<WorktreeId> = trees.iter().copied().collect();
        let mut tickets = Vec::new();
        self.sessions.retain(|id, session| {
            let left =
                ids.contains(id) || session.row.is_some_and(|row| trees.contains(&row.worktree));
            if !left {
                return true;
            }
            tickets.extend(session.queued);
            session.leave()
        });
        for ticket in tickets {
            self.queue.remove(&ticket);
        }
        out.push(Action::Push);
    }

    fn done(
        &mut self,
        id: SessionId,
        read: ReadId,
        found: Option<Found>,
        now: Instant,
        out: &mut Vec<Action>,
    ) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        // A read of an ended epoch: the new epoch already freed its place.
        let Some(inflight) = session.inflight.filter(|inflight| inflight.read == read) else {
            return;
        };
        session.inflight = None;
        self.reads -= 1;
        if session.row.is_none() {
            self.sessions.remove(&id);
        } else if self.reloading || inflight.ignore || read.view != self.view {
            session.give_up_if_spent();
            if !self.reloading && session.needs_read() {
                session.again = false;
                self.request(id, now, out);
            }
        } else {
            self.apply(id, inflight.row_gen, found, now, out);
        }
        self.pump(now, out);
    }

    /// Applies a current read's result. It runs before the next queued read
    /// starts.
    fn apply(
        &mut self,
        id: SessionId,
        started: u64,
        found: Option<Found>,
        now: Instant,
        out: &mut Vec<Action>,
    ) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let mut push = false;
        if let Some(found) = found {
            // A turn's user item never changes once named, so a read that ran
            // ahead of its row still names the turns the row names.
            for (turn, item) in [found.running, found.last].into_iter().flatten() {
                let Some(item) = item else { continue };
                if let Some(tracked) = &mut session.turn
                    && tracked.id == turn
                    && known(&tracked.item) != Some(item.as_str())
                {
                    tracked.item = Item::Known(item.clone());
                    push = true;
                }
                if let Some((ended, named)) = &mut session.last_ended
                    && *ended == turn
                    && known(named) != Some(item.as_str())
                {
                    *named = Item::Known(item);
                    push = true;
                }
            }
            if started == session.row_gen
                && session
                    .row
                    .and_then(|row| usize::try_from(row.questions).ok())
                    == Some(found.questions.len())
            {
                // A retry that finds the same questions shows nothing new.
                let questions = Some((started, found.questions));
                push |= session.questions != questions;
                session.questions = questions;
            }
            // A later change that waits for its own read keeps the push.
            if !session.again && session.owed.take().is_some() {
                push = true;
            }
        }
        session.give_up_if_spent();
        let turn_try = session.turn.as_ref().and_then(|turn| {
            turn.tries
                .checked_sub(1)
                .filter(|_| turn.item == Item::Unknown)
        });
        let question_try = (!session.again
            && session.questions.is_none()
            && session.row.is_some_and(|row| row.questions > 0))
        .then_some(session.question_tries);
        if let Some(attempt) = turn_try.into_iter().chain(question_try).min()
            && let Some(wait) = RETRIES.get(usize::from(attempt))
        {
            session.question_tries += u8::from(question_try == Some(attempt));
            let at = now + *wait;
            session.retry_at = Some(at);
            self.timers.push(Reverse((at, id, Timer::Retry)));
            out.push(Action::Timer);
        }
        if session.again {
            session.again = false;
            self.request(id, now, out);
        }
        if push {
            out.push(Action::Push);
        }
    }

    fn tick(&mut self, now: Instant, out: &mut Vec<Action>) {
        let mut end = false;
        while self
            .timers
            .peek()
            .is_some_and(|Reverse((at, ..))| *at <= now)
        {
            let Some(Reverse((at, id, timer))) = self.timers.pop() else {
                break;
            };
            let Some(session) = self.sessions.get_mut(&id) else {
                continue;
            };
            match timer {
                Timer::Push if session.owed == Some(at) => {
                    session.owed = None;
                    out.push(Action::Push);
                }
                Timer::Retry if session.retry_at == Some(at) => {
                    session.retry_at = None;
                    if session.needs_read() && session.inflight.is_none() {
                        self.request(id, now, out);
                    }
                }
                Timer::Watchdog(read)
                    if session
                        .inflight
                        .is_some_and(|inflight| inflight.read == read) =>
                {
                    end = true;
                }
                _ => {}
            }
        }
        if end {
            out.push(Action::EndEpoch);
        }
    }

    /// Reads now, or after the read in flight (`again`), or when a place
    /// frees (the queue).
    fn request(&mut self, id: SessionId, now: Instant, out: &mut Vec<Action>) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        if session.inflight.is_some() {
            session.again = true;
        } else if !self.reloading {
            if session.queued.is_none() {
                session.queued = Some(self.queue_seq);
                self.queue.insert(self.queue_seq, id);
                self.queue_seq += 1;
            }
            self.pump(now, out);
        }
    }

    fn start(&mut self, id: SessionId, now: Instant, out: &mut Vec<Action>) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let read = ReadId {
            epoch: self.epoch,
            view: self.view,
            seq: self.seq,
        };
        self.seq += 1;
        if let Some(turn) = &mut session.turn
            && turn.item == Item::Unknown
        {
            turn.tries += 1;
        }
        session.retry_at = None;
        session.queued = None;
        session.again = false;
        session.inflight = Some(Inflight {
            read,
            row_gen: session.row_gen,
            ignore: false,
        });
        self.reads += 1;
        self.timers
            .push(Reverse((now + READ_WATCHDOG, id, Timer::Watchdog(read))));
        out.push(Action::Read(id, read));
    }

    /// Starts queued reads while places are free.
    fn pump(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.reloading {
            return;
        }
        while self.reads < READS
            && let Some((_, id)) = self.queue.pop_first()
        {
            self.start(id, now, out);
        }
    }

    /// A change's push waits for its read, at most [`PUSH_WAIT`]; a later
    /// change never moves the deadline.
    fn owe(&mut self, id: SessionId, now: Instant, out: &mut Vec<Action>) {
        if let Some(session) = self.sessions.get_mut(&id)
            && session.owed.is_none()
        {
            let at = now + PUSH_WAIT;
            session.owed = Some(at);
            self.timers.push(Reverse((at, id, Timer::Push)));
            out.push(Action::Timer);
        }
    }

    /// Reads for the sessions that need one and have none in flight or
    /// queued; a read in flight from an old view reads again when it ends.
    fn read_needed(&mut self, now: Instant, out: &mut Vec<Action>) {
        let ids: Vec<SessionId> = self
            .sessions
            .iter()
            .filter(|(_, session)| {
                session.inflight.is_none() && session.queued.is_none() && session.needs_read()
            })
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            self.request(id, now, out);
        }
    }
}

#[cfg(test)]
mod tests {
    //! The transition table (ARCHITECTURE §10b): one case per row, then the
    //! event orders that earlier review runs found, the limits and the
    //! serving rules.

    use super::*;

    struct Rig {
        state: SessionDetailState,
        now: Instant,
        tree: WorktreeId,
    }

    impl Rig {
        fn new() -> Self {
            Self {
                state: SessionDetailState::default(),
                now: Instant::now(),
                tree: WorktreeId::new(),
            }
        }

        fn step(&mut self, event: Event) -> Vec<Action> {
            step(&mut self.state, event, self.now)
        }

        fn facts(&self, running: Option<TurnId>, last: Option<TurnId>, questions: u32) -> Row {
            Row {
                worktree: self.tree,
                running,
                last,
                end: None,
                questions,
            }
        }

        fn row(
            &mut self,
            id: SessionId,
            running: Option<TurnId>,
            last: Option<TurnId>,
            questions: u32,
        ) -> Vec<Action> {
            let row = self.facts(running, last, questions);
            self.step(Event::Row(id, row))
        }

        fn later(&mut self, wait: Duration) -> Vec<Action> {
            self.now += wait;
            self.step(Event::Tick)
        }

        fn done(
            &mut self,
            id: SessionId,
            read: ReadId,
            found: impl Into<Option<Found>>,
        ) -> Vec<Action> {
            self.step(Event::Done(id, read, found.into()))
        }

        fn session(&self, id: SessionId) -> &Session {
            &self.state.sessions[&id]
        }

        fn shown(&self, id: SessionId) -> (usize, Option<ItemId>, Option<ItemId>) {
            let shown = self.state.shown(&id);
            (
                shown.questions.len(),
                shown.last.and_then(|(_, item)| item.parse().ok()),
                shown.running.and_then(|item| item.parse().ok()),
            )
        }

        fn shown_ids(&self, id: SessionId) -> (usize, Option<String>, Option<String>) {
            let shown = self.state.shown(&id);
            (
                shown.questions.len(),
                shown.last.map(|(_, item)| item.to_owned()),
                shown.running.map(str::to_owned),
            )
        }
    }

    fn read_of(actions: &[Action], id: SessionId) -> ReadId {
        actions
            .iter()
            .find_map(|action| match action {
                Action::Read(of, read) if *of == id => Some(*read),
                _ => None,
            })
            .expect("a read of the session")
    }

    fn reads(actions: &[Action]) -> usize {
        actions
            .iter()
            .filter(|action| matches!(action, Action::Read(..)))
            .count()
    }

    fn found(
        running: Option<(TurnId, Option<ItemId>)>,
        last: Option<(TurnId, Option<ItemId>)>,
        questions: usize,
    ) -> Found {
        Found {
            running: running.map(|(turn, item)| (turn, item.map(|id| id.to_string()))),
            last: last.map(|(turn, item)| (turn, item.map(|id| id.to_string()))),
            questions: (0..questions).map(|index| index.to_string()).collect(),
        }
    }

    const FIRST: ReadId = ReadId {
        epoch: 0,
        view: 0,
        seq: 0,
    };
    const SECOND: ReadId = ReadId { seq: 1, ..FIRST };

    #[test]
    fn a_last_turn_end_survives_a_new_view() {
        let mut rig = Rig::new();
        let (id, last, running, item) = (
            SessionId::new(),
            TurnId::new(),
            TurnId::new(),
            ItemId::new(),
        );
        let end = Some(("completed", Timestamp(1234)));
        let row = Row {
            end,
            ..rig.facts(None, Some(last), 0)
        };
        rig.step(Event::Row(id, row));
        rig.done(id, FIRST, found(None, Some((last, Some(item))), 0));
        rig.step(Event::ReloadStart);
        rig.step(Event::NewEpoch);
        let row = rig.facts(Some(running), None, 0);
        rig.step(Event::Install(vec![(id, row)]));
        let shown = rig.state.shown(&id);
        assert_eq!(shown.last, Some((last, item.to_string().as_str())));
        assert_eq!(shown.end, end, "the new view must show the last turn end");
    }

    #[test]
    fn row_a_known_last_turn_keeps_its_item() {
        let mut rig = Rig::new();
        let (id, running, last, item) = (
            SessionId::new(),
            TurnId::new(),
            TurnId::new(),
            ItemId::new(),
        );
        rig.row(id, None, Some(last), 0);
        rig.done(id, FIRST, found(None, Some((last, Some(item))), 0));
        rig.row(id, Some(running), None, 0);
        rig.done(
            id,
            SECOND,
            found(Some((running, Some(ItemId::new()))), None, 0),
        );

        let actions = rig.row(id, None, Some(last), 0);
        assert_eq!(reads(&actions), 0, "a named turn needs no read");
        assert_eq!(
            rig.state.shown(&id).last,
            Some((last, item.to_string().as_str()))
        );
    }

    #[test]
    fn row_a_known_last_turn_survives_its_replayed_running_row() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        let actions = rig.row(id, None, Some(turn), 0);
        rig.done(
            id,
            read_of(&actions, id),
            found(None, Some((turn, Some(item))), 0),
        );
        let running = rig.row(id, Some(turn), None, 0);
        let ended = rig.row(id, None, Some(turn), 0);
        assert_eq!(
            rig.state.shown(&id).last,
            Some((turn, item.to_string().as_str())),
            "the replay must keep the known item"
        );
        assert_eq!(
            reads(&running) + reads(&ended),
            0,
            "the turn is already named"
        );
    }

    #[test]
    fn a_replay_before_the_install_keeps_one_chain() {
        let mut rig = Rig::new();
        let (id, first, next) = (SessionId::new(), TurnId::new(), TurnId::new());
        let (first_item, next_item) = (ItemId::new(), ItemId::new());
        let read = read_of(&rig.row(id, Some(first), None, 0), id);
        rig.done(id, read, found(Some((first, Some(first_item))), None, 0));

        rig.step(Event::ReloadStart);
        assert_eq!(reads(&rig.row(id, Some(first), None, 0)), 0);
        let end = Some(("completed", Timestamp(1234)));
        let ended = Row {
            end,
            ..rig.facts(None, Some(first), 0)
        };
        assert_eq!(reads(&rig.step(Event::Row(id, ended))), 0);
        assert_eq!(reads(&rig.row(id, Some(next), None, 0)), 0);
        let row = rig.facts(Some(next), None, 0);
        let actions = rig.step(Event::Install(vec![(id, row)]));
        assert_eq!(reads(&actions), 1);
        assert_eq!(
            rig.state.shown(&id).last,
            Some((first, first_item.to_string().as_str()))
        );
        assert_eq!(rig.state.shown(&id).end, end);
        rig.done(
            id,
            read_of(&actions, id),
            found(Some((next, Some(next_item))), None, 0),
        );
        assert_eq!(rig.shown(id), (0, Some(first_item), Some(next_item)));
        assert_eq!(rig.state.shown(&id).end, end);
    }

    #[test]
    fn a_replay_of_an_older_running_row_before_the_install_shows_one_role() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        let read = read_of(&rig.row(id, Some(turn), None, 0), id);
        rig.done(id, read, found(Some((turn, Some(item))), None, 0));

        rig.step(Event::ReloadStart);
        assert_eq!(reads(&rig.row(id, Some(turn), None, 0)), 0);
        let row = rig.facts(Some(turn), None, 0);
        assert_eq!(reads(&rig.step(Event::Install(vec![(id, row)]))), 0);
        assert_eq!(rig.shown(id), (0, None, Some(item)));
        assert_eq!(rig.state.shown(&id).end, None);
    }

    #[test]
    fn a_session_removal_visits_only_that_session() {
        let mut rig = Rig::new();
        let busy: Vec<_> = (0..READS)
            .map(|_| {
                let id = SessionId::new();
                (id, read_of(&rig.row(id, None, None, 1), id))
            })
            .collect();
        let queued: Vec<_> = (0..READS)
            .map(|_| {
                let id = SessionId::new();
                assert_eq!(reads(&rig.row(id, None, None, 1)), 0);
                id
            })
            .collect();
        let gone = queued[0];
        assert_eq!(rig.step(Event::Gone(gone)), [Action::Push]);
        assert!(!rig.state.sessions.contains_key(&gone));
        assert_eq!(
            rig.state.queue.len(),
            queued.len() - 1,
            "a session removal must remove only its ticket"
        );
        let started: Vec<_> = busy
            .into_iter()
            .flat_map(|(id, read)| {
                rig.done(id, read, None)
                    .into_iter()
                    .filter_map(|action| match action {
                        Action::Read(started, _) => Some(started),
                        _ => None,
                    })
            })
            .collect();
        assert_eq!(started, queued[1..]);
    }

    #[test]
    fn row_a_new_running_turn_reads_and_owes_its_push() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        assert_eq!(
            rig.row(id, Some(turn), None, 0),
            [Action::Read(id, FIRST), Action::Timer]
        );
        let session = rig.session(id);
        assert_eq!(session.row_gen, 1);
        assert_eq!(
            session.turn,
            Some(Turn {
                id: turn,
                item: Item::Unknown,
                tries: 1,
                running: true
            })
        );
        assert_eq!(session.owed, Some(rig.now + Duration::from_secs(5)));
    }

    #[test]
    fn row_a_running_turn_that_ends_unnamed_reads_and_owes_its_push() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        rig.row(id, Some(turn), None, 0);
        rig.done(id, FIRST, found(Some((turn, None)), None, 0));
        let actions = rig.row(id, None, Some(turn), 0);
        assert_eq!(actions, [Action::Read(id, SECOND), Action::Timer]);
        let session = rig.session(id);
        assert_eq!(session.last_ended, Some((turn, Item::Unknown)));
        assert_eq!(
            session.turn.as_ref().map(|turn| (turn.running, turn.tries)),
            Some((false, 1))
        );
    }

    #[test]
    fn row_a_named_running_turn_that_ends_pushes_now_without_a_read() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, Some(turn), None, 0);
        rig.done(id, FIRST, found(Some((turn, Some(item))), None, 0));
        assert_eq!(rig.row(id, None, Some(turn), 0), [Action::Push]);
        assert_eq!(
            rig.session(id).last_ended,
            Some((turn, Item::Known(item.to_string())))
        );
        assert_eq!(rig.shown(id), (0, Some(item), None));
    }

    #[test]
    fn row_a_newer_last_turn_than_the_running_one_is_read() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        let (running, last, item) = (TurnId::new(), TurnId::new(), ItemId::new());
        let read = read_of(&rig.row(id, Some(running), None, 0), id);
        rig.done(
            id,
            read,
            found(Some((running, Some(ItemId::new()))), None, 0),
        );

        let actions = rig.row(id, None, Some(last), 0);
        assert_eq!(reads(&actions), 1, "the newer last turn needs a read");
        rig.done(
            id,
            read_of(&actions, id),
            found(None, Some((last, Some(item))), 0),
        );
        assert_eq!(
            rig.state.shown(&id).last,
            Some((last, item.to_string().as_str()))
        );
    }

    #[test]
    fn row_a_question_change_clears_the_questions_and_reads() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        assert_eq!(
            rig.row(id, None, None, 1),
            [Action::Read(id, FIRST), Action::Timer]
        );
        rig.done(id, FIRST, found(None, None, 1));
        assert_eq!(rig.shown(id).0, 1);
        // The same count with a new question: an upsert with a count above
        // 0 clears the questions and reads again.
        let actions = rig.row(id, None, None, 1);
        assert_eq!(actions, [Action::Read(id, SECOND), Action::Timer]);
        assert_eq!(rig.shown(id).0, 0);
        assert!(rig.session(id).questions.is_none());
        // During that read, another change sets `again` and owes no new
        // timer: the push keeps its deadline.
        assert_eq!(rig.row(id, None, None, 2), []);
        assert!(rig.session(id).again);
    }

    #[test]
    fn row_any_other_change_pushes_now() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        assert_eq!(rig.row(id, None, None, 0), [Action::Push]);
        assert_eq!(rig.row(id, None, None, 0), [Action::Push]);
        assert_eq!(rig.session(id).row_gen, 2);
    }

    #[test]
    fn row_a_current_read_names_the_turns_serves_questions_pushes_and_retries() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        rig.row(id, Some(turn), None, 1);
        let actions = rig.done(id, FIRST, found(Some((turn, None)), None, 1));
        // A retry timer for the unnamed turn, and the owed push.
        assert_eq!(actions, [Action::Timer, Action::Push]);
        let session = rig.session(id);
        assert_eq!(session.retry_at, Some(rig.now + RETRIES[0]));
        assert_eq!(session.turn.as_ref().map(|turn| turn.tries), Some(1));
        assert_eq!(session.owed, None);
        assert_eq!(rig.shown(id), (1, None, None));
        // A count the read does not match serves no questions.
        rig.row(id, Some(turn), None, 2);
        rig.done(id, SECOND, found(Some((turn, None)), None, 1));
        assert_eq!(rig.shown(id).0, 0);
    }

    #[test]
    fn row_a_read_from_an_old_view_or_epoch_is_discarded_and_read_again() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, Some(turn), None, 1);
        let row = rig.facts(Some(turn), None, 1);
        assert_eq!(rig.step(Event::Install(vec![(id, row)])), [Action::Push]);
        assert!(rig.session(id).again);
        let actions = rig.done(id, FIRST, found(Some((turn, Some(item))), None, 1));
        let next = ReadId { view: 1, ..SECOND };
        assert_eq!(actions, [Action::Read(id, next)]);
        assert_eq!(
            rig.shown(id),
            (0, None, None),
            "an old view's read was used"
        );
        // A read of an ended epoch changes nothing at all.
        rig.step(Event::NewEpoch);
        assert_eq!(rig.done(id, next, found(None, None, 1)), []);
        assert_eq!(rig.state.reads, 1);
    }

    #[test]
    fn row_the_watchdog_ends_the_epoch_and_the_new_epoch_frees_every_place() {
        let mut rig = Rig::new();
        let started: Vec<_> = (0..=READS)
            .filter_map(|_| {
                let id = SessionId::new();
                let actions = rig.row(id, Some(TurnId::new()), None, 0);
                (reads(&actions) != 0).then(|| (id, read_of(&actions, id)))
            })
            .collect();
        assert_eq!(rig.state.reads, READS);
        assert_eq!(rig.state.queue.len(), 1);
        // If no read answers, the read deadline ends the epoch.
        assert!(
            !rig.later(Duration::from_secs(60) - Duration::from_millis(1))
                .contains(&Action::EndEpoch)
        );
        assert!(
            rig.later(Duration::from_millis(1))
                .contains(&Action::EndEpoch)
        );
        // The new epoch frees every place and reads again, within the limit.
        let actions = rig.step(Event::NewEpoch);
        assert_eq!(reads(&actions), READS);
        assert_eq!(rig.state.reads, READS);
        assert_eq!(rig.state.queue.len(), 1);
        // Reads of the ended epoch that answer late change nothing.
        for (id, read) in started {
            assert_eq!(rig.done(id, read, None), []);
        }
        assert_eq!(rig.state.reads, READS);
    }

    #[test]
    fn a_read_has_its_own_deadline() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        let first = read_of(&rig.row(id, None, None, 1), id);
        rig.later(Duration::from_secs(1));
        rig.done(id, first, found(None, None, 1));
        rig.later(Duration::from_secs(1));
        assert_eq!(reads(&rig.row(id, None, None, 1)), 1);

        assert!(
            !rig.later(Duration::from_secs(58))
                .contains(&Action::EndEpoch),
            "the first read deadline must not end the second read"
        );
        assert!(
            rig.later(Duration::from_secs(2))
                .contains(&Action::EndEpoch)
        );
    }

    #[test]
    fn row_a_failed_read_keeps_the_owed_push_until_its_deadline_and_retries() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        rig.row(id, Some(turn), None, 1);
        assert_eq!(rig.done(id, FIRST, None), [Action::Timer]);
        let session = rig.session(id);
        assert!(session.questions.is_none());
        assert_eq!(session.turn.as_ref().map(|turn| turn.tries), Some(1));
        assert_eq!(rig.later(RETRIES[0]), [Action::Read(id, SECOND)]);
        assert_eq!(
            rig.later(Duration::from_secs(5).saturating_sub(RETRIES[0])),
            [Action::Push]
        );
    }

    #[test]
    fn a_failed_question_read_is_retried_with_bounded_waits() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        let actions = rig.row(id, None, None, 1);
        let mut read = read_of(&actions, id);
        let millisecond = Duration::from_millis(1);
        for wait in [
            Duration::from_millis(250),
            Duration::from_secs(1),
            Duration::from_secs(3),
        ] {
            rig.done(id, read, None);
            assert_eq!(rig.shown(id).0, 0);
            assert_eq!(reads(&rig.later(wait.saturating_sub(millisecond))), 0);
            let actions = rig.later(millisecond);
            assert_eq!(reads(&actions), 1, "no question retry after {wait:?}");
            read = read_of(&actions, id);
        }
        rig.done(id, read, None);
        assert_eq!(reads(&rig.later(Duration::from_secs(10))), 0);
        let actions = rig.row(id, None, None, 1);
        rig.done(id, read_of(&actions, id), None);
        assert_eq!(reads(&rig.later(Duration::from_millis(250))), 1);
    }

    #[test]
    fn row_the_retry_timer_reads_only_with_no_read_in_flight() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        rig.row(id, Some(turn), None, 0);
        rig.done(id, FIRST, found(Some((turn, None)), None, 0));
        // A question change starts a read before the retry is due.
        rig.row(id, Some(turn), None, 1);
        assert_eq!(rig.later(RETRIES[0]), []);
        rig.done(id, SECOND, found(Some((turn, None)), None, 1));
        assert_eq!(
            rig.later(RETRIES[1]),
            [Action::Read(id, ReadId { seq: 2, ..FIRST })]
        );
    }

    #[test]
    fn row_a_push_deadline_is_fixed_and_fires_once() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        rig.row(id, None, None, 1);
        assert_eq!(
            rig.later(Duration::from_secs(5) - Duration::from_millis(1)),
            []
        );
        // A later change does not move the deadline.
        rig.row(id, None, None, 2);
        assert_eq!(rig.later(Duration::from_millis(1)), [Action::Push]);
        assert_eq!(rig.later(Duration::from_secs(5)), []);
    }

    #[test]
    fn row_a_session_gone_with_a_read_in_flight_ignores_the_read() {
        let mut rig = Rig::new();
        let (id, other) = (SessionId::new(), SessionId::new());
        rig.row(id, None, None, 1);
        rig.row(other, None, None, 1);
        assert_eq!(rig.step(Event::Gone(id)), [Action::Push]);
        assert_eq!(rig.state.reads, 2, "the read keeps its place until it ends");
        // It comes back during the read: the old read is ignored, and a new
        // one follows it.
        rig.row(id, None, None, 1);
        let actions = rig.done(id, FIRST, found(None, None, 1));
        let next = ReadId { seq: 2, ..FIRST };
        assert_eq!(actions, [Action::Read(id, next)]);
        assert_eq!(rig.shown(id).0, 0);
        // Gone again, the end of its read removes it.
        rig.step(Event::Gone(id));
        assert_eq!(rig.done(id, next, found(None, None, 1)), []);
        assert!(!rig.state.sessions.contains_key(&id));
        assert_eq!(rig.state.reads, 1);
    }

    #[test]
    fn row_a_reload_start_clears_every_question_and_keeps_the_reads() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        rig.row(id, None, None, 1);
        rig.done(id, FIRST, found(None, None, 1));
        rig.row(SessionId::new(), None, None, 1);
        assert_eq!(rig.step(Event::ReloadStart), []);
        assert_eq!(rig.shown(id).0, 0);
        assert_eq!(rig.state.reads, 1);
    }

    #[test]
    fn row_a_read_that_ends_during_a_reload_is_discarded() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        let read = read_of(&rig.row(id, None, None, 1), id);
        rig.step(Event::ReloadStart);
        let actions = rig.done(id, read, found(None, None, 1));
        assert_eq!(
            rig.shown(id).0,
            0,
            "the read filled questions during the reload"
        );
        assert_eq!(reads(&actions), 0);
        let row = rig.facts(None, None, 1);
        assert_eq!(reads(&rig.step(Event::Install(vec![(id, row)]))), 1);
    }

    #[test]
    fn row_an_install_reads_what_the_new_view_needs_and_drops_the_rest() {
        let mut rig = Rig::new();
        let (named, asking, left) = (SessionId::new(), SessionId::new(), SessionId::new());
        let (turn, item) = (TurnId::new(), ItemId::new());
        rig.row(named, Some(turn), None, 0);
        rig.done(named, FIRST, found(Some((turn, Some(item))), None, 0));
        rig.row(asking, None, None, 1);
        rig.done(asking, SECOND, found(None, None, 1));
        rig.row(left, None, None, 0);
        rig.step(Event::ReloadStart);
        let rows = vec![
            (named, rig.facts(Some(turn), None, 0)),
            (asking, rig.facts(None, None, 1)),
        ];
        let actions = rig.step(Event::Install(rows));
        assert_eq!(rig.state.view, 1);
        assert_eq!(
            actions
                .iter()
                .filter(|action| matches!(action, Action::Read(..)))
                .collect::<Vec<_>>(),
            [&Action::Read(
                asking,
                ReadId {
                    view: 1,
                    seq: 2,
                    ..FIRST
                }
            )]
        );
        assert!(!rig.state.sessions.contains_key(&left));
        assert_eq!(rig.shown(named), (0, None, Some(item)));
    }

    #[test]
    fn row_a_new_epoch_reads_unnamed_turns_and_questions_and_keeps_the_tries() {
        let mut rig = Rig::new();
        let (unnamed, asking, idle) = (SessionId::new(), SessionId::new(), SessionId::new());
        let turn = TurnId::new();
        rig.row(unnamed, Some(turn), None, 0);
        rig.done(unnamed, FIRST, found(Some((turn, None)), None, 0));
        rig.row(asking, None, None, 1);
        rig.row(idle, None, None, 0);
        let actions = rig.step(Event::NewEpoch);
        assert_eq!(reads(&actions), 2);
        for id in [unnamed, asking] {
            assert_eq!(read_of(&actions, id).epoch, 1);
        }
        assert_eq!(
            rig.session(unnamed).turn.as_ref().map(|turn| turn.tries),
            Some(2)
        );
        assert_eq!(rig.state.reads, 2);
    }

    #[test]
    fn a_turn_never_named_costs_at_most_four_reads_per_phase() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        let mut count = reads(&rig.row(id, Some(turn), None, 0));
        let mut pushes = 0;
        for wait in [
            Duration::ZERO,
            RETRIES[0],
            RETRIES[1],
            RETRIES[2],
            RETRIES[2],
        ] {
            count += reads(&rig.later(wait));
            if let Some(inflight) = rig.session(id).inflight {
                let actions = rig.done(id, inflight.read, found(Some((turn, None)), None, 0));
                pushes += usize::from(actions.contains(&Action::Push));
            }
        }
        assert_eq!(count, 4);
        // Only the owed push: a retry that finds nothing shows nothing new.
        assert_eq!(pushes, 1);
        assert_eq!(
            rig.session(id).turn.as_ref().map(|turn| &turn.item),
            Some(&Item::GaveUp)
        );
        count = reads(&rig.row(id, None, Some(turn), 0));
        for wait in [
            Duration::ZERO,
            RETRIES[0],
            RETRIES[1],
            RETRIES[2],
            RETRIES[2],
        ] {
            if let Some(inflight) = rig.session(id).inflight {
                rig.done(id, inflight.read, found(None, Some((turn, None)), 0));
            }
            count += reads(&rig.later(wait));
        }
        assert_eq!(count, 4, "after the end");
        assert_eq!(rig.later(Duration::from_secs(60)), []);
    }

    #[test]
    fn reads_stay_within_32_in_all_and_1_per_session() {
        let mut rig = Rig::new();
        let ids: Vec<SessionId> = (0..40).map(|_| SessionId::new()).collect();
        let mut started = 0;
        for id in &ids {
            started += reads(&rig.row(*id, None, None, 1));
            // A second change during the read never starts a second read.
            started += reads(&rig.row(*id, None, None, 1));
        }
        assert_eq!(started, READS);
        // A read's result is applied before the next queued read starts.
        let actions = rig.done(ids[0], FIRST, found(None, None, 1));
        assert_eq!(
            actions[0],
            Action::Read(ids[32], ReadId { seq: 32, ..FIRST })
        );
        assert_eq!(rig.state.reads, READS);
        assert_eq!(rig.state.queue.len(), 8);
    }

    #[test]
    fn a_follow_up_read_waits_behind_the_queue() {
        let mut rig = Rig::new();
        let (id, queued) = (SessionId::new(), SessionId::new());
        let read = read_of(&rig.row(id, None, None, 1), id);
        for _ in 1..32 {
            rig.row(SessionId::new(), None, None, 1);
        }
        assert_eq!(reads(&rig.row(queued, None, None, 1)), 0);
        assert_eq!(reads(&rig.row(id, None, None, 1)), 0);
        let actions = rig.done(id, read, found(None, None, 1));
        assert!(
            matches!(actions.as_slice(), [Action::Read(next, _)] if *next == queued),
            "the queued session must read before the follow-up: {actions:?}"
        );
    }

    #[test]
    fn a_returning_session_waits_at_the_back_of_the_queue() {
        let mut rig = Rig::new();
        let busy = SessionId::new();
        let actions = rig.row(busy, None, None, 1);
        let first = read_of(&actions, busy);
        for _ in 1..READS {
            assert_eq!(reads(&rig.row(SessionId::new(), None, None, 1)), 1);
        }
        let (returning, next) = (SessionId::new(), SessionId::new());
        assert_eq!(reads(&rig.row(returning, None, None, 1)), 0);
        rig.step(Event::Gone(returning));
        assert_eq!(reads(&rig.row(next, None, None, 1)), 0);
        assert_eq!(reads(&rig.row(returning, None, None, 1)), 0);
        let actions = rig.done(busy, first, found(None, None, 1));
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, Action::Read(id, _) if *id == next)),
            "the returning session took its old queue slot"
        );
        assert_eq!(reads(&actions), 1);
    }

    #[test]
    fn a_queue_holds_only_current_waiters() {
        let mut rig = Rig::new();
        let busy = SessionId::new();
        let first = read_of(&rig.row(busy, None, None, 1), busy);
        for _ in 1..32 {
            assert_eq!(reads(&rig.row(SessionId::new(), None, None, 1)), 1);
        }
        let (oldest, returning) = (SessionId::new(), SessionId::new());
        assert_eq!(reads(&rig.row(oldest, None, None, 1)), 0);
        assert_eq!(reads(&rig.row(returning, None, None, 1)), 0);
        for cycle in 1..=1000 {
            rig.step(Event::Gone(returning));
            assert_eq!(reads(&rig.row(returning, None, None, 1)), 0);
            if cycle % 100 == 0 {
                assert_eq!(
                    rig.state.queue.len() - 1,
                    1,
                    "the queue must have one ticket in addition to the oldest after {cycle} cycles"
                );
            }
        }
        assert_eq!(rig.state.queue.len(), 2);

        let actions = rig.done(busy, first, found(None, None, 1));
        assert_eq!(reads(&actions), 1);
        let next = read_of(&actions, oldest);
        assert_eq!(rig.state.queue.len(), 1);
        let actions = rig.done(oldest, next, found(None, None, 1));
        assert_eq!(reads(&actions), 1);
        read_of(&actions, returning);
        assert!(rig.state.queue.is_empty());
    }

    #[test]
    fn reads_are_counted_when_they_start() {
        let mut rig = Rig::new();
        let (id, turn) = (SessionId::new(), TurnId::new());
        let first = read_of(&rig.row(id, Some(turn), None, 0), id);
        rig.done(id, first, None);
        let mut actions = rig.later(Duration::from_millis(250));
        let mut count = 1 + reads(&actions);
        for _ in 0..3 {
            let read = read_of(&actions, id);
            rig.step(Event::ReloadStart);
            let row = rig.facts(Some(turn), None, 0);
            count += reads(&rig.step(Event::Install(vec![(id, row)])));
            actions = rig.done(id, read, None);
            count += reads(&actions);
        }
        assert_eq!(count, 4, "discarded reads must count toward the limit");
        assert_eq!(rig.session(id).turn.as_ref().unwrap().item, Item::GaveUp);
    }

    #[test]
    fn a_read_ahead_of_its_row_names_the_turn_the_row_names() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, Some(turn), None, 0);
        // The daemon's row already ended the turn.
        rig.done(id, FIRST, found(None, Some((turn, Some(item))), 0));
        assert_eq!(rig.shown(id), (0, None, Some(item)));
        assert_eq!(rig.row(id, None, Some(turn), 0), [Action::Push]);
        assert_eq!(rig.shown(id), (0, Some(item), None));
    }

    #[test]
    fn a_read_failure_after_a_question_change_serves_no_old_question_key() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        rig.row(id, None, None, 1);
        rig.done(id, FIRST, found(None, None, 1));
        rig.row(id, None, None, 1);
        rig.done(id, SECOND, None);
        assert_eq!(rig.shown(id).0, 0);
    }

    #[test]
    fn a_reload_during_a_read_serves_only_the_new_views_read() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        rig.row(id, None, None, 1);
        rig.step(Event::ReloadStart);
        let row = rig.facts(None, None, 1);
        rig.step(Event::Install(vec![(id, row)]));
        // The old read ends at the very row generation it started at.
        rig.state.sessions.get_mut(&id).unwrap().row_gen = 1;
        let actions = rig.done(id, FIRST, found(None, None, 1));
        assert_eq!(rig.shown(id).0, 0, "the old view's read filled the new one");
        rig.done(id, read_of(&actions, id), found(None, None, 1));
        assert_eq!(rig.shown(id).0, 1);
    }

    #[test]
    fn a_follow_restart_keeps_the_named_turns_without_a_read() {
        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, None, Some(turn), 0);
        rig.done(id, FIRST, found(None, Some((turn, Some(item))), 0));
        rig.step(Event::ReloadStart);
        let row = rig.facts(None, Some(turn), 0);
        assert_eq!(reads(&rig.step(Event::Install(vec![(id, row)]))), 0);
        assert_eq!(rig.shown(id), (0, Some(item), None));
    }

    #[test]
    fn a_later_change_during_an_owed_push_waits_for_its_own_read() {
        let mut rig = Rig::new();
        let id = SessionId::new();
        rig.row(id, None, None, 1);
        rig.later(Duration::from_secs(1));
        rig.row(id, None, None, 2);
        // The first read ends: the later change's read follows, and the push
        // waits for it.
        let actions = rig.done(id, FIRST, found(None, None, 1));
        assert_eq!(actions, [Action::Read(id, SECOND)]);
        assert_eq!(rig.shown(id).0, 0);
        let actions = rig.done(id, SECOND, found(None, None, 2));
        assert_eq!(actions, [Action::Push]);
        assert_eq!(rig.shown(id).0, 2);
    }

    #[test]
    fn a_worktree_that_leaves_drops_its_queued_reads_details_and_reads_in_flight() {
        let mut rig = Rig::new();
        let busy: Vec<SessionId> = (0..READS).map(|_| SessionId::new()).collect();
        for id in &busy {
            rig.row(*id, None, None, 1);
        }
        let (queued, named, other) = (SessionId::new(), SessionId::new(), WorktreeId::new());
        rig.tree = other;
        rig.row(queued, None, None, 1);
        assert!(rig.session(queued).queued.is_some());
        rig.row(named, None, None, 0);
        rig.state.sessions.get_mut(&named).unwrap().last_ended =
            Some((TurnId::new(), Item::Known(ItemId::new().to_string())));
        // One busy session also lives in the worktree that leaves.
        rig.state.sessions.get_mut(&busy[0]).unwrap().row = Some(rig.facts(None, None, 1));
        assert_eq!(rig.step(Event::WorktreesGone(vec![other])), [Action::Push]);
        assert!(rig.state.queue.is_empty());
        assert!(!rig.state.sessions.contains_key(&queued));
        assert!(!rig.state.sessions.contains_key(&named));
        assert_eq!(rig.shown(named), (0, None, None));
        // Its read in flight is ignored; the place frees; nothing queued starts.
        assert_eq!(rig.done(busy[0], FIRST, found(None, None, 1)), []);
        assert_eq!(rig.state.reads, READS - 1);
    }

    #[test]
    fn a_removed_project_clears_the_sessions_of_all_its_worktrees() {
        let mut rig = Rig::new();
        let trees = [WorktreeId::new(), WorktreeId::new()];
        let mut ids = Vec::new();
        for tree in trees {
            rig.tree = tree;
            let id = SessionId::new();
            rig.row(id, Some(TurnId::new()), None, 1);
            ids.push(id);
        }
        rig.tree = WorktreeId::new();
        let kept = SessionId::new();
        rig.row(kept, None, None, 0);
        rig.step(Event::WorktreesGone(trees.to_vec()));
        for id in &ids {
            assert!(rig.session(*id).row.is_none(), "still shown");
            let read = rig.session(*id).inflight.unwrap().read;
            assert_eq!(rig.done(*id, read, found(None, None, 1)), []);
            assert!(!rig.state.sessions.contains_key(id));
        }
        assert!(rig.state.sessions.contains_key(&kept));
        assert_eq!(rig.state.reads, 0);
    }

    #[test]
    fn a_new_running_turn_during_a_read_makes_one_more_read() {
        let mut rig = Rig::new();
        let (id, first, second) = (SessionId::new(), TurnId::new(), TurnId::new());
        rig.row(id, Some(first), None, 0);
        assert_eq!(reads(&rig.row(id, Some(second), None, 0)), 0);
        let actions = rig.done(id, FIRST, found(Some((first, None)), None, 0));
        assert_eq!(reads(&actions), 1);
        assert_eq!(
            rig.session(id).turn.as_ref().map(|turn| turn.id),
            Some(second)
        );
    }

    #[test]
    fn an_unnamed_running_turn_never_hides_the_last_ended_turns_group() {
        let mut rig = Rig::new();
        let (id, first, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, None, Some(first), 0);
        rig.done(id, FIRST, found(None, Some((first, Some(item))), 0));
        rig.row(id, Some(TurnId::new()), None, 0);
        assert_eq!(rig.shown(id), (0, Some(item), None));
    }

    #[test]
    fn hosted_message_id_requires_user_item_and_survives_end_and_reload() {
        use fleet_core::model::{HarnessKind, HarnessRef, LastTurn, PermissionMode, SessionState};
        use serde_json::json;

        let mut rig = Rig::new();
        let (id, turn, item) = (SessionId::new(), TurnId::new(), ItemId::new());
        rig.row(id, Some(turn), None, 0);
        let detail_without_item: SessionDetail = serde_json::from_value(json!({
            "session": {
                "id": id, "root": id, "depth": 0, "worktree_id": rig.tree, "cwd": "/",
                "harness": HarnessRef::new(HarnessKind::Fake), "permission_mode": PermissionMode::Ask,
                "title": "chat", "state": SessionState::Running { turn },
                "created_at": 0, "last_active_at": 0,
            },
            "running_turn_hosted_message_id": "web-msg-1",
        }))
        .unwrap();
        rig.done(id, FIRST, Found::of(&detail_without_item));
        assert_eq!(
            rig.shown_ids(id),
            (0, None, None),
            "hosted message ID must not appear before turns.user_item is set"
        );

        let detail_with_item: SessionDetail = serde_json::from_value(json!({
            "session": {
                "id": id, "root": id, "depth": 0, "worktree_id": rig.tree, "cwd": "/",
                "harness": HarnessRef::new(HarnessKind::Fake), "permission_mode": PermissionMode::Ask,
                "title": "chat", "state": SessionState::Running { turn },
                "created_at": 0, "last_active_at": 0,
            },
            "running_turn_user_item": item,
            "running_turn_hosted_message_id": "web-msg-1",
        }))
        .unwrap();
        let actions = rig.later(RETRIES[0]);
        let second = read_of(&actions, id);
        rig.done(id, second, Found::of(&detail_with_item));
        assert_eq!(rig.shown_ids(id), (0, None, Some("web-msg-1".to_owned())));

        let end = Some(("completed", Timestamp(1234)));
        let ended_row = Row {
            end,
            ..rig.facts(None, Some(turn), 0)
        };
        assert_eq!(rig.step(Event::Row(id, ended_row)), [Action::Push]);
        assert_eq!(rig.shown_ids(id), (0, Some("web-msg-1".to_owned()), None));

        rig.step(Event::ReloadStart);
        rig.step(Event::NewEpoch);
        let actions = rig.step(Event::Install(vec![(id, ended_row)]));
        assert_eq!(reads(&actions), 0);
        assert_eq!(rig.shown_ids(id), (0, Some("web-msg-1".to_owned()), None));

        // A non-hosted ended turn still uses the internal Fleet ItemId.
        let (local_turn, local_item) = (TurnId::new(), ItemId::new());
        let local_detail: SessionDetail = serde_json::from_value(json!({
            "session": {
                "id": id, "root": id, "depth": 0, "worktree_id": rig.tree, "cwd": "/",
                "harness": HarnessRef::new(HarnessKind::Fake), "permission_mode": PermissionMode::Ask,
                "title": "chat", "state": SessionState::Idle,
                "created_at": 0, "last_active_at": 0,
                "last_turn": LastTurn::new(local_turn, Timestamp(5678), &fleet_core::event::TurnOutcome::Completed),
            },
            "last_turn_user_item": local_item,
        }))
        .unwrap();
        let actions = rig.row(id, None, Some(local_turn), 0);
        let third = read_of(&actions, id);
        rig.done(id, third, Found::of(&local_detail));
        assert_eq!(rig.shown_ids(id), (0, Some(local_item.to_string()), None));
    }
}
