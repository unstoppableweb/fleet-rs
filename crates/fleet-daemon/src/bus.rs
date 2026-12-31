//! The daemon event bus: one ordered journal, many filtered subscribers.
//!
//! Every durable event gets a sequence number within the daemon's [`Epoch`]
//! and is appended to a bounded in-memory ring (bounded by count *and*
//! approximate bytes) so reconnecting clients can resume from a [`Cursor`].
//! Each subscriber has two lanes:
//!
//! - **Lifecycle lane**: a bounded queue of durable events, bounded by count
//!   *and* approximate bytes. It never drops silently: when it overflows, the
//!   subscription is marked *lagged* (and unregistered, so nothing more is
//!   queued for it) and the consumer receives [`Delivery::Lagged`] and must
//!   re-list.
//! - **Delta lane**: lossy streaming increments, coalesced per
//!   `(session, item, stream)` in a keyed map and bounded in bytes (excess is
//!   dropped and counted). A durable `ItemUpserted` supersedes (discards) the
//!   item's pending deltas, because upserts carry the full content. Deltas are
//!   not journaled and do not advance cursors.
//!
//! Ordering guarantee: a delta is delivered only after every durable event
//! that was enqueued to the same subscriber before the delta was published,
//! so consumers always see an item's creation before its first delta, and a
//! delta never lands after the upsert that superseded it.
//!
//! Durable fan-out happens under the journal lock (O(subscribers) `try_send`s
//! — subscribers are interfaces, not sessions, so they are few) which makes
//! replay-then-live registration lossless and duplicate-free. Deltas use a
//! separate read-mostly subscriber list and per-subscriber locks, so the
//! streaming hot path never contends with journaling.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use fleet_core::event::{
    ApprovalRequest, ContentBlock, Decision, Delta, EventKind, Item, ItemBody,
};
use fleet_core::question::Reply;
use fleet_core::{ItemId, ProjectId, SessionEvent, SessionId};
use fleet_protocol::event::{Cursor, Epoch, EventBody, SnapshotReason, SubscriptionFilter};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{Notify, mpsc};

/// Tunables for the bus.
#[derive(Debug, Clone, Copy)]
pub struct BusConfig {
    /// Max durable events retained for cursor replay (at least 1).
    pub journal_capacity: usize,
    /// Max approximate bytes retained in the journal.
    pub journal_bytes: usize,
    /// Per-subscriber lifecycle lane capacity, in events. A slot is an `Arc`
    /// of the event the journal also holds, so room is cheap *while the
    /// journal still holds it*; it is what absorbs a burst (a thousand turns
    /// ending in the same moment is tens of thousands of events) without
    /// resetting a healthy subscriber. The journal evicts by bytes, though,
    /// and a lane keeps what it holds alive after that: see `lane_bytes`.
    pub lane_capacity: usize,
    /// Per-subscriber cap on the approximate bytes a lifecycle lane holds
    /// (the same measure as `journal_bytes`). A subscriber that stops
    /// consuming (a stalled socket) pins at most this much beyond the
    /// journal's own bound, however large its events are; reaching it lags
    /// the subscriber exactly like reaching `lane_capacity`.
    pub lane_bytes: usize,
    /// Per-subscriber cap on pending delta bytes.
    pub delta_bytes: usize,
}

impl Default for BusConfig {
    fn default() -> Self {
        Self {
            journal_capacity: 16_384,
            journal_bytes: 64 << 20,
            lane_capacity: 16_384,
            lane_bytes: 16 << 20,
            delta_bytes: 4 << 20,
        }
    }
}

/// A durable event with its journal position.
#[derive(Debug, Clone)]
pub struct Journaled {
    /// Journal position.
    pub cursor: Cursor,
    /// Shared payload (one allocation per event regardless of subscriber count).
    pub body: Arc<EventBody>,
    transcript: Option<Arc<(SessionId, Option<ProjectId>)>>,
}

impl Journaled {
    fn matches(&self, filter: &SubscriptionFilter) -> bool {
        self.transcript.as_deref().map_or_else(
            || filter.matches(&self.body),
            |&(session, project)| filter.matches_session_activity(session, project),
        )
    }
}

/// Why a subscription could not start at the requested cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("snapshot required: {0:?}")]
pub struct SnapshotRequired(pub SnapshotReason);

/// Handle to publish into the bus. Cheap to clone.
#[derive(Debug, Clone)]
pub struct EventBus {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    epoch: Epoch,
    config: BusConfig,
    next_sub: AtomicU64,
    state: Mutex<State>,
    /// Read-mostly copy of the subscriber list for the delta path.
    delta_subs: RwLock<Vec<Arc<Subscriber>>>,
    published: AtomicU64,
    deltas_coalesced: AtomicU64,
    deltas_dropped: AtomicU64,
    lagged: AtomicU64,
}

#[derive(Debug)]
struct State {
    /// Sequence number of the most recently journaled event (0 = none yet).
    seq: u64,
    journal: VecDeque<(Journaled, usize)>,
    journal_bytes: usize,
    subscribers: Vec<Arc<Subscriber>>,
    announced_delegations: HashMap<SessionId, u32>,
}

/// What a lifecycle lane carries: the event and its approximate size, which
/// the consumer subtracts from [`Subscriber::lane_bytes`] when it takes it.
type Queued = (Journaled, usize);

#[derive(Debug)]
struct Subscriber {
    id: u64,
    filter: SubscriptionFilter,
    lane: mpsc::Sender<Queued>,
    /// Approximate bytes currently queued in `lane`. Only `publish` (under
    /// the journal lock) adds; the consumer subtracts.
    lane_bytes: AtomicUsize,
    /// Seq of the last durable event successfully enqueued to `lane`.
    enqueued: AtomicU64,
    deltas: Mutex<DeltaSlots>,
    delta_notify: Notify,
    lagged: AtomicBool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StreamKind {
    Text,
    ToolOutput,
}

fn stream_of(delta: &Delta) -> (StreamKind, usize) {
    match delta {
        Delta::Text { text } => (StreamKind::Text, text.len()),
        Delta::ToolOutput { text } => (StreamKind::ToolOutput, text.len()),
    }
}

type DeltaKey = (SessionId, ItemId, StreamKind);

#[derive(Debug, Default)]
struct DeltaSlots {
    pending: HashMap<DeltaKey, Slot>,
    next_order: u64,
    bytes: usize,
}

#[derive(Debug)]
struct Slot {
    order: u64,
    /// Durable seq this delta must follow (subscriber's `enqueued` at push).
    after: u64,
    project: Option<ProjectId>,
    delta: Delta,
}

/// A coalesced delta ready for delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingDelta {
    /// Emitting session.
    pub session: SessionId,
    /// Project of the session (for envelope reconstruction).
    pub project: Option<ProjectId>,
    /// Item being streamed.
    pub item: ItemId,
    /// Merged increment.
    pub delta: Delta,
}

/// Bus counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BusStats {
    /// Durable events journaled.
    pub published: u64,
    /// Deltas merged into an already pending delta.
    pub deltas_coalesced: u64,
    /// Deltas dropped because a subscriber's pending-delta cap was reached.
    pub deltas_dropped: u64,
    /// Subscribers that overflowed their lifecycle lane.
    pub lagged: u64,
    /// Subscribers still being fed. One that overflowed (lagged) is no longer
    /// counted: it only has to be told to re-list.
    pub subscribers: usize,
    /// Durable events currently retained.
    pub journal_len: usize,
    /// Approximate bytes currently retained.
    pub journal_bytes: usize,
    /// Current journal position.
    pub head: Cursor,
}

impl EventBus {
    /// Creates a bus for a new daemon run.
    #[must_use]
    pub fn new(epoch: Epoch, config: BusConfig) -> Self {
        let config = BusConfig {
            journal_capacity: config.journal_capacity.max(1),
            ..config
        };
        Self {
            inner: Arc::new(Inner {
                epoch,
                config,
                next_sub: AtomicU64::new(1),
                state: Mutex::new(State {
                    seq: 0,
                    journal: VecDeque::with_capacity(config.journal_capacity.min(1024)),
                    journal_bytes: 0,
                    subscribers: Vec::new(),
                    announced_delegations: HashMap::new(),
                }),
                delta_subs: RwLock::new(Vec::new()),
                published: AtomicU64::new(0),
                deltas_coalesced: AtomicU64::new(0),
                deltas_dropped: AtomicU64::new(0),
                lagged: AtomicU64::new(0),
            }),
        }
    }

    /// This run's epoch.
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.inner.epoch
    }

    /// Position of the latest journaled event.
    #[must_use]
    pub fn head(&self) -> Cursor {
        let seq = self.inner.state.lock().seq;
        Cursor {
            epoch: self.inner.epoch,
            seq,
        }
    }

    #[cfg(test)]
    pub(crate) fn announced_delegation(&self, child: SessionId) -> Option<u32> {
        self.inner
            .state
            .lock()
            .announced_delegations
            .get(&child)
            .copied()
    }

    /// Publishes an event. Durable events are journaled and fanned out to
    /// lifecycle lanes; session deltas go to delta lanes. Never blocks on
    /// slow subscribers.
    pub fn publish(&self, mut body: EventBody) {
        body.hide_keys();
        if let EventBody::Session { project, event } = &body
            && let EventKind::ItemDelta { item, delta } = &event.kind
        {
            self.publish_delta(&body, *project, event, *item, delta);
            return;
        }
        if matches!(body, EventBody::SessionCommands(_)) {
            self.publish_ephemeral(body);
            return;
        }
        self.publish_journaled(body, None);
    }

    pub(crate) fn invalidate_transcript(&self, session: SessionId, project: Option<ProjectId>) {
        self.publish_journaled(
            EventBody::SnapshotRequired {
                reason: SnapshotReason::HistoryReconciled,
            },
            Some(Arc::new((session, project))),
        );
    }

    fn publish_journaled(
        &self,
        body: EventBody,
        transcript: Option<Arc<(SessionId, Option<ProjectId>)>>,
    ) {
        let inner = &*self.inner;
        let size = approx_bytes(&body);
        let body = Arc::new(body);
        let superseded = superseded_item(&body);
        let mut state = inner.state.lock();
        if let EventBody::DelegationUpserted(record) = body.as_ref() {
            let announced = state.announced_delegations.get(&record.child).copied();
            let terminal_notified = record.status.is_terminal() && record.notified;
            if terminal_notified && announced == Some(record.generation) {
                return;
            }
            if announced.is_none_or(|generation| generation < record.generation) {
                if terminal_notified {
                    state
                        .announced_delegations
                        .insert(record.child, record.generation);
                } else if announced.is_some() {
                    state.announced_delegations.remove(&record.child);
                }
            }
        }
        state.seq += 1;
        let seq = state.seq;
        let entry = Journaled {
            cursor: Cursor {
                epoch: inner.epoch,
                seq,
            },
            body,
            transcript,
        };
        // Evicted entries are dropped after the lock is released: the last
        // reference to an old event frees its payload, and that work has no
        // business inside the one lock every session publishes through.
        let mut evicted_first = None;
        let mut evicted_more = Vec::new();
        while !state.journal.is_empty()
            && (state.journal.len() >= inner.config.journal_capacity
                || state.journal_bytes + size > inner.config.journal_bytes)
        {
            if let Some((old, old_size)) = state.journal.pop_front() {
                state.journal_bytes -= old_size;
                if evicted_first.is_none() {
                    evicted_first = Some(old);
                } else {
                    evicted_more.push(old);
                }
            }
        }
        state.journal.push_back((entry.clone(), size));
        state.journal_bytes += size;
        let mut prune = false;
        for sub in &state.subscribers {
            if sub.lagged.load(Ordering::Relaxed) || !entry.matches(&sub.filter) {
                continue;
            }
            if let Some((session, item)) = superseded {
                sub.drop_pending_deltas(session, item);
            }
            match sub.offer(&entry, size, inner.config.lane_bytes) {
                Offer::Queued => sub.enqueued.store(seq, Ordering::Release),
                Offer::Full => {
                    // This subscriber can no longer be kept consistent
                    // incrementally; it must re-list.
                    sub.mark_lagged();
                    inner.lagged.fetch_add(1, Ordering::Relaxed);
                    prune = true;
                }
                Offer::Closed => prune = true,
            }
        }
        if prune {
            // Gone, or lagged: either way nothing more is delivered to it.
            let finished =
                |s: &Arc<Subscriber>| s.lane.is_closed() || s.lagged.load(Ordering::Relaxed);
            state.subscribers.retain(|s| !finished(s));
            inner.delta_subs.write().retain(|s| !finished(s));
        }
        drop(state);
        drop((evicted_first, evicted_more));
        inner.published.fetch_add(1, Ordering::Relaxed);
    }

    /// Publishes a state upsert that is **not journaled**: it takes no
    /// sequence number, so it can never push other events out of the ring or
    /// be replayed, and it reaches only the subscriptions that match it (which
    /// for a command set is the one open session's). It travels in the
    /// lifecycle lane at the current journal head, after every durable event
    /// published before it, so a consumer that resumes from its cursor loses
    /// nothing it could have had. Whoever needs the state after a gap reads it
    /// again (`get_session_commands`, `open_session`).
    fn publish_ephemeral(&self, body: EventBody) {
        let inner = &*self.inner;
        let size = ephemeral_bytes(&body);
        let body = Arc::new(body);
        let mut state = inner.state.lock();
        let entry = Journaled {
            cursor: Cursor {
                epoch: inner.epoch,
                seq: state.seq,
            },
            body,
            transcript: None,
        };
        let mut prune = false;
        for sub in &state.subscribers {
            if sub.lagged.load(Ordering::Relaxed) || !sub.filter.matches(&entry.body) {
                continue;
            }
            match sub.offer(&entry, size, inner.config.lane_bytes) {
                // `enqueued` stays: it names the last *durable* event, which
                // is what a delta batch is consistent with.
                Offer::Queued => {}
                Offer::Full => {
                    sub.mark_lagged();
                    inner.lagged.fetch_add(1, Ordering::Relaxed);
                    prune = true;
                }
                Offer::Closed => prune = true,
            }
        }
        if prune {
            let finished =
                |s: &Arc<Subscriber>| s.lane.is_closed() || s.lagged.load(Ordering::Relaxed);
            state.subscribers.retain(|s| !finished(s));
            inner.delta_subs.write().retain(|s| !finished(s));
        }
        // Not counted in `published`: that is the durable (journaled) rate.
    }

    fn publish_delta(
        &self,
        body: &EventBody,
        project: Option<ProjectId>,
        event: &SessionEvent,
        item: ItemId,
        delta: &Delta,
    ) {
        let inner = &*self.inner;
        let subs = inner.delta_subs.read();
        for sub in subs.iter() {
            if sub.lagged.load(Ordering::Relaxed) || !sub.filter.matches(body) {
                continue;
            }
            match sub.push_delta(
                event.session,
                project,
                item,
                delta,
                inner.config.delta_bytes,
            ) {
                Push::Merged => {
                    inner.deltas_coalesced.fetch_add(1, Ordering::Relaxed);
                }
                Push::Dropped => {
                    inner.deltas_dropped.fetch_add(1, Ordering::Relaxed);
                }
                Push::Queued => {}
            }
        }
    }

    /// Whether any live subscription wants `session_commands` events of
    /// `session` (it lists the session and asked for command sets). A scan of
    /// the subscribers, which are interfaces and therefore few.
    #[must_use]
    pub fn watches_commands(&self, session: SessionId) -> bool {
        let state = self.inner.state.lock();
        state.subscribers.iter().any(|sub| {
            !sub.lagged.load(Ordering::Relaxed)
                && !sub.lane.is_closed()
                && sub.filter.wants_commands(session)
        })
    }

    /// Subscribes with `filter`. With `after`, replays every retained durable
    /// event after that cursor (matching the filter) before live events.
    pub fn subscribe(
        &self,
        mut filter: SubscriptionFilter,
        after: Option<Cursor>,
    ) -> Result<Subscription, SnapshotRequired> {
        // `matches` binary-searches the id lists.
        filter.normalize();
        let inner = &*self.inner;
        let (tx, rx) = mpsc::channel(inner.config.lane_capacity);
        let mut state = inner.state.lock();
        let sub = Arc::new(Subscriber {
            id: inner.next_sub.fetch_add(1, Ordering::Relaxed),
            filter,
            lane: tx,
            lane_bytes: AtomicUsize::new(0),
            enqueued: AtomicU64::new(state.seq),
            deltas: Mutex::new(DeltaSlots::default()),
            delta_notify: Notify::new(),
            lagged: AtomicBool::new(false),
        });
        let mut backlog = VecDeque::new();
        if let Some(after) = after {
            if after.epoch != inner.epoch {
                return Err(SnapshotRequired(SnapshotReason::EpochChanged));
            }
            let oldest = state
                .journal
                .front()
                .map_or(state.seq + 1, |(e, _)| e.cursor.seq);
            if after.seq > state.seq || after.seq + 1 < oldest {
                return Err(SnapshotRequired(SnapshotReason::CursorExpired));
            }
            // Journal seqs are contiguous, so the start index is arithmetic.
            let skip = usize::try_from(after.seq + 1 - oldest).unwrap_or(usize::MAX);
            backlog.extend(
                state
                    .journal
                    .iter()
                    .skip(skip)
                    .filter(|(entry, _)| entry.matches(&sub.filter))
                    .map(|(e, _)| e.clone()),
            );
        }
        let head = Cursor {
            epoch: inner.epoch,
            seq: state.seq,
        };
        state.subscribers.push(Arc::clone(&sub));
        inner.delta_subs.write().push(Arc::clone(&sub));
        drop(state);
        Ok(Subscription {
            sub,
            rx,
            backlog,
            head,
            delivered: head.seq,
            ready: VecDeque::new(),
        })
    }

    /// Counters.
    #[must_use]
    pub fn stats(&self) -> BusStats {
        let inner = &*self.inner;
        let state = inner.state.lock();
        BusStats {
            published: inner.published.load(Ordering::Relaxed),
            deltas_coalesced: inner.deltas_coalesced.load(Ordering::Relaxed),
            deltas_dropped: inner.deltas_dropped.load(Ordering::Relaxed),
            lagged: inner.lagged.load(Ordering::Relaxed),
            subscribers: state.subscribers.len(),
            journal_len: state.journal.len(),
            journal_bytes: state.journal_bytes,
            head: Cursor {
                epoch: inner.epoch,
                seq: state.seq,
            },
        }
    }
}

/// Approximate retained size of an item: its text plus a fixed overhead for
/// structured parts. Cheap (no serialization); used to bound what is held
/// in memory (the journal, the actor's write-behind buffer).
pub(crate) fn item_bytes(item: &Item) -> usize {
    match &item.body {
        ItemBody::Message { content, .. } => content
            .iter()
            .map(|b| match b {
                ContentBlock::Text { text } => text.len(),
                ContentBlock::Image { .. } => 96,
                ContentBlock::Resource { uri, attachment } => {
                    uri.len() + attachment.as_ref().map_or(0, |a| a.name.len() + 64)
                }
            })
            .sum(),
        ItemBody::Reasoning { text } | ItemBody::FocusedResponse { text } => text.len(),
        ItemBody::ToolCall(call) => {
            call.title.len() + call.output.as_ref().map_or(0, String::len) + 256
        }
        ItemBody::Plan {
            entries,
            markdown,
            explanation,
        } => {
            entries.iter().map(|e| e.text.len() + 8).sum::<usize>()
                + markdown.as_ref().map_or(0, String::len)
                + explanation.as_ref().map_or(0, String::len)
        }
        ItemBody::TurnEnd(outcome) => match outcome {
            fleet_core::event::TurnOutcome::Failed { message, .. } => message.len() + 32,
            _ => 32,
        },
        ItemBody::Notice(notice) => notice.code.len() + notice.message.len() + 32,
        ItemBody::AccountTransition(c) => 64 + c.connection.len() + c.from.len() + c.to.len(),
        ItemBody::HarnessTransition(t) => {
            128 + t.impacted.iter().map(|b| b.id.len() + 32).sum::<usize>()
        }
        ItemBody::SessionCreated { .. } => 32,
        ItemBody::SessionLabels { labels, .. } => 64 + labels.value_bytes(),
        ItemBody::SessionState {
            state, previous, ..
        } => {
            64 + [Some(state), previous.as_ref()]
                .into_iter()
                .flatten()
                .map(|s| match s {
                    fleet_core::model::SessionState::Failed { reason } => reason.len(),
                    _ => 0,
                })
                .sum::<usize>()
        }
    }
}

/// Approximate retained size of an event: payload text plus a fixed overhead.
/// Cheap (no serialization); used only for journal bounding.
fn approx_bytes(body: &EventBody) -> usize {
    const OVERHEAD: usize = 160;
    OVERHEAD
        + match body {
            EventBody::Session { event, .. } => match &event.kind {
                EventKind::ItemUpserted { item } => item_bytes(item),
                EventKind::ApprovalRequested { request } => request_bytes(request),
                EventKind::ApprovalResolved { decision, .. } => decision_bytes(decision),
                _ => 0,
            },
            EventBody::ScheduledSendUpserted(send) => scheduled_bytes(send),
            EventBody::BackgroundJobFinished { id, .. } => 64 + id.len(),
            EventBody::WorktreeGroupUpserted(group) => 128 + group.label.as_str().len(),
            EventBody::WorktreeGroupRemoved { .. } => 32,
            EventBody::SessionUpserted(row) => 512 + row.labels.value_bytes(),
            EventBody::WorktreeUpserted(_) => 512,
            EventBody::ProjectUpserted(_) | EventBody::WorktreeStatus { .. } => 256,
            _ => 0,
        }
}

/// Approximate size of a scheduled send: its text (up to the prompt limit,
/// so a fixed guess would let repeated updates outgrow the journal's bound),
/// attachment paths and names, the creator tree, client's name and error
/// text, plus a fixed part. A scheduled send's content is text only
/// (`schedule_send` refuses other blocks), so this counts all of it.
fn scheduled_bytes(send: &fleet_core::scheduled::ScheduledSend) -> usize {
    const FIXED: usize = 256;
    const PER_PART: usize = 32;
    let content: usize = send
        .input
        .content
        .iter()
        .map(|block| match block {
            fleet_core::event::ContentBlock::Text { text } => text.len() + PER_PART,
            _ => PER_PART,
        })
        .sum();
    let attachments: usize = send
        .input
        .attachments
        .iter()
        .map(|a| a.path.as_os_str().len() + a.name.as_ref().map_or(0, String::len) + PER_PART)
        .sum();
    let client = match &send.created_by {
        fleet_core::scheduled::ScheduledBy::Client { client } => client.len(),
        fleet_core::scheduled::ScheduledBy::UsageLimit { .. }
        | fleet_core::scheduled::ScheduledBy::Unknown => 0,
    };
    let creator = match &send.creator {
        Some(fleet_core::scheduled::ScheduledCreator::Session { tree, .. }) => tree
            .capacity()
            .saturating_mul(std::mem::size_of::<SessionId>()),
        _ => 0,
    };
    FIXED
        + content
        + attachments
        + client
        + creator
        + send
            .error
            .iter()
            .chain(
                send.last_occurrence
                    .iter()
                    .filter_map(|last| last.error.as_ref()),
            )
            .map(|error| error.code.len() + error.message.len())
            .sum::<usize>()
}

/// Approximate size of an approval request: a fixed part, plus the
/// questions' text when it asks questions (their count is not capped, so a
/// fixed guess could let a few large requests outgrow the journal's bound),
/// or the plan's when it proposes one.
fn request_bytes(request: &ApprovalRequest) -> usize {
    const FIXED: usize = 512;
    const PER_PART: usize = 32;
    if let Some(plan) = request.subject.plan() {
        return FIXED + plan.len();
    }
    match request.subject.questions() {
        Some((_, questions)) => {
            FIXED
                + questions
                    .iter()
                    .map(|q| {
                        q.id.len()
                            + q.header.len()
                            + q.prompt.len()
                            + q.placeholder.as_ref().map_or(0, String::len)
                            + PER_PART
                            + q.options()
                                .iter()
                                .map(|o| {
                                    o.label.len()
                                        + o.description.as_ref().map_or(0, String::len)
                                        + o.preview.as_ref().map_or(0, String::len)
                                        + PER_PART
                                })
                                .sum::<usize>()
                    })
                    .sum::<usize>()
        }
        None => FIXED,
    }
}

/// Approximate size of a decision: the answers' text, if any.
fn decision_bytes(decision: &Decision) -> usize {
    const PER_PART: usize = 32;
    match decision {
        Decision::Answers { answers } => answers
            .iter()
            .map(|a| {
                a.question.len()
                    + PER_PART
                    + match &a.reply {
                        Reply::Given {
                            chosen,
                            text,
                            notes,
                        } => {
                            chosen.iter().map(String::len).sum::<usize>()
                                + text.as_ref().map_or(0, String::len)
                                + notes.as_ref().map_or(0, String::len)
                        }
                        Reply::Unanswered { .. } | Reply::Unknown => 0,
                    }
            })
            .sum(),
        Decision::Answered { text } => text.len(),
        Decision::Selected { message, .. } => message.as_ref().map_or(0, String::len),
        Decision::Cancelled => 0,
    }
}

/// Approximate size of an unjournaled event on a lane (what the lane's byte
/// cap counts): a command set is its names and descriptions plus a fixed
/// overhead per entry.
fn ephemeral_bytes(body: &EventBody) -> usize {
    const OVERHEAD: usize = 160;
    const PER_ENTRY: usize = 64;
    OVERHEAD
        + match body {
            EventBody::SessionCommands(set) => set
                .commands
                .iter()
                .map(|c| c.name.len() + c.description.len() + c.argument_hint.len() + PER_ENTRY)
                .sum(),
            _ => 0,
        }
}

/// The `(session, item)` whose pending deltas a durable event supersedes.
fn superseded_item(body: &EventBody) -> Option<(SessionId, ItemId)> {
    match body {
        EventBody::Session { event, .. } => match &event.kind {
            EventKind::ItemUpserted { item } => Some((event.session, item.id)),
            _ => None,
        },
        _ => None,
    }
}

enum Push {
    Queued,
    Merged,
    Dropped,
}

/// What happened to an event offered to a lifecycle lane.
enum Offer {
    Queued,
    /// Over the count or byte cap: the subscriber lags.
    Full,
    /// The consumer is gone.
    Closed,
}

impl Subscriber {
    /// Queues `entry` unless the lane is at its count cap or holding `cap`
    /// bytes. The first event is always accepted, so one event larger than
    /// the cap cannot lag an empty lane. Called under the journal lock.
    fn offer(&self, entry: &Journaled, size: usize, cap: usize) -> Offer {
        let queued = self.lane_bytes.load(Ordering::Relaxed);
        if queued > 0 && queued + size > cap {
            return Offer::Full;
        }
        // Count before sending: the consumer may take the event, and
        // subtract, the moment it is in the lane.
        self.lane_bytes.fetch_add(size, Ordering::Relaxed);
        match self.lane.try_send((entry.clone(), size)) {
            Ok(()) => Offer::Queued,
            Err(error) => {
                self.lane_bytes.fetch_sub(size, Ordering::Relaxed);
                match error {
                    mpsc::error::TrySendError::Full(_) => Offer::Full,
                    mpsc::error::TrySendError::Closed(_) => Offer::Closed,
                }
            }
        }
    }

    /// Flags the subscriber as lagged. Its consumer is told to re-list before
    /// anything else, so the deltas pending for it will never be delivered:
    /// they are released now (up to `delta_bytes`) instead of when it ends.
    fn mark_lagged(&self) {
        self.lagged.store(true, Ordering::Relaxed);
        drop(std::mem::take(&mut *self.deltas.lock()));
        self.delta_notify.notify_one();
    }

    fn push_delta(
        &self,
        session: SessionId,
        project: Option<ProjectId>,
        item: ItemId,
        delta: &Delta,
        cap: usize,
    ) -> Push {
        let (kind, len) = stream_of(delta);
        let mut slots = self.deltas.lock();
        // Re-checked under the lock: a subscriber that lagged since the
        // caller looked has just had its pending deltas released.
        if self.lagged.load(Ordering::Relaxed) || slots.bytes + len > cap {
            return Push::Dropped;
        }
        let after = self.enqueued.load(Ordering::Acquire);
        let was_empty = slots.pending.is_empty();
        slots.bytes += len;
        let result = if let Some(slot) = slots.pending.get_mut(&(session, item, kind)) {
            // Same stream: concatenation always succeeds.
            if let Err(unmerged) = slot.delta.try_merge(delta.clone()) {
                slot.delta = unmerged;
            }
            slot.after = after;
            Push::Merged
        } else {
            let order = slots.next_order;
            slots.next_order += 1;
            slots.pending.insert(
                (session, item, kind),
                Slot {
                    order,
                    after,
                    project,
                    delta: delta.clone(),
                },
            );
            Push::Queued
        };
        drop(slots);
        if was_empty {
            self.delta_notify.notify_one();
        }
        result
    }

    fn drop_pending_deltas(&self, session: SessionId, item: ItemId) {
        let mut slots = self.deltas.lock();
        if slots.pending.is_empty() {
            return;
        }
        for kind in [StreamKind::Text, StreamKind::ToolOutput] {
            if let Some(slot) = slots.pending.remove(&(session, item, kind)) {
                slots.bytes -= stream_of(&slot.delta).1;
            }
        }
    }
}

/// What a subscription consumer receives next.
#[derive(Debug)]
pub enum Delivery {
    /// A durable event, in journal order.
    Event(Journaled),
    /// Coalesced deltas, consistent with every durable event up to `after`.
    Deltas {
        /// Journal position the consumer has applied when these are delivered.
        after: Cursor,
        /// Deltas in first-arrival order.
        items: Vec<PendingDelta>,
    },
    /// The lifecycle lane overflowed; re-list and resubscribe.
    Lagged,
}

/// A live subscription. Dropping it unsubscribes (pruned on the next publish).
#[derive(Debug)]
pub struct Subscription {
    sub: Arc<Subscriber>,
    rx: mpsc::Receiver<Queued>,
    backlog: VecDeque<Journaled>,
    head: Cursor,
    /// Seq of the last durable event delivered (or the head at subscribe).
    delivered: u64,
    ready: VecDeque<PendingDelta>,
}

impl Subscription {
    /// Subscriber id (unique within the bus).
    #[must_use]
    pub fn id(&self) -> u64 {
        self.sub.id
    }

    /// Journal position at subscription time (after any replayed backlog).
    #[must_use]
    pub fn head(&self) -> Cursor {
        self.head
    }

    /// Waits for the next delivery. Durable events take priority; deltas are
    /// delivered once every durable event enqueued before them was delivered.
    /// A consumer that wants to rate-limit deltas can sleep between calls —
    /// deltas keep coalescing meanwhile.
    pub async fn next(&mut self) -> Option<Delivery> {
        if let Some(entry) = self.backlog.pop_front() {
            return Some(Delivery::Event(entry));
        }
        loop {
            if self.sub.lagged.load(Ordering::Relaxed) {
                self.release_lane();
                return Some(Delivery::Lagged);
            }
            if let Ok(entry) = self.rx.try_recv() {
                return Some(self.delivered(entry));
            }
            if let Some(items) = self.take_ready_deltas() {
                let after = Cursor {
                    epoch: self.head.epoch,
                    seq: self.delivered,
                };
                return Some(Delivery::Deltas { after, items });
            }
            tokio::select! {
                biased;
                entry = self.rx.recv() => return entry.map(|e| self.delivered(e)),
                () = self.sub.delta_notify.notified() => {}
            }
        }
    }

    fn delivered(&mut self, (entry, size): Queued) -> Delivery {
        self.sub.lane_bytes.fetch_sub(size, Ordering::Relaxed);
        self.delivered = self.delivered.max(entry.cursor.seq);
        Delivery::Event(entry)
    }

    /// The subscriber lagged: it re-lists, so nothing still queued for it is
    /// ever delivered. Drop it now rather than when the subscription ends (a
    /// consumer that polls again after a stall gets here; one that never does
    /// is bounded by `lane_bytes`).
    fn release_lane(&mut self) {
        self.rx.close();
        while self.rx.try_recv().is_ok() {}
        self.ready.clear();
    }

    /// Takes pending deltas when they are all ordered after durable events
    /// already delivered; otherwise leaves them (a durable event is queued).
    fn take_ready_deltas(&mut self) -> Option<Vec<PendingDelta>> {
        if !self.ready.is_empty() {
            return Some(self.ready.drain(..).collect());
        }
        let mut slots = self.sub.deltas.lock();
        if slots.pending.is_empty() {
            return None;
        }
        if slots.pending.values().any(|s| s.after > self.delivered) {
            return None;
        }
        let mut batch: Vec<(DeltaKey, Slot)> = slots.pending.drain().collect();
        slots.bytes = 0;
        drop(slots);
        batch.sort_unstable_by_key(|(_, s)| s.order);
        Some(
            batch
                .into_iter()
                .map(|((session, item, _), s)| PendingDelta {
                    session,
                    project: s.project,
                    item,
                    delta: s.delta,
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::Timestamp;
    use fleet_core::event::Role;
    use fleet_core::model::SessionState;
    use fleet_protocol::event::Topics;

    fn all() -> SubscriptionFilter {
        SubscriptionFilter {
            projects: vec![],
            sessions: vec![],
            include_deltas: true,
            include_commands: false,
            include_catalogs: false,
            include_jobs: false,
            topics: Topics::ALL,
        }
    }

    fn session_event(session: SessionId, kind: EventKind) -> EventBody {
        EventBody::Session {
            project: None,
            event: SessionEvent {
                session,
                seq: 0,
                at: Timestamp(0),
                kind,
            },
        }
    }

    fn state_event(session: SessionId) -> EventBody {
        session_event(
            session,
            EventKind::State {
                state: SessionState::Idle,
            },
        )
    }

    fn delta_event(session: SessionId, item: ItemId, text: &str) -> EventBody {
        session_event(
            session,
            EventKind::ItemDelta {
                item,
                delta: Delta::Text { text: text.into() },
            },
        )
    }

    fn upsert_event(session: SessionId, item: ItemId, text: &str) -> EventBody {
        session_event(
            session,
            EventKind::ItemUpserted {
                item: Item {
                    id: item,
                    turn: None,
                    native_id: None,
                    parent: None,
                    body: ItemBody::Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text { text: text.into() }],
                    },
                    order: None,
                    created_at: None,
                    source: None,
                    hosted_message_id: None,
                },
            },
        )
    }

    fn config(journal: usize, lane: usize) -> BusConfig {
        BusConfig {
            journal_capacity: journal,
            lane_capacity: lane,
            ..BusConfig::default()
        }
    }

    fn bus(journal: usize, lane: usize) -> EventBus {
        EventBus::new(Epoch(1), config(journal, lane))
    }

    async fn next_seq(sub: &mut Subscription) -> u64 {
        match sub.next().await {
            Some(Delivery::Event(e)) => e.cursor.seq,
            other => panic!("expected event, got {other:?}"),
        }
    }

    async fn next_deltas(sub: &mut Subscription) -> (Cursor, Vec<PendingDelta>) {
        match sub.next().await {
            Some(Delivery::Deltas { after, items }) => (after, items),
            other => panic!("expected deltas, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn live_events_arrive_in_order() {
        let bus = bus(16, 16);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let s = SessionId::new();
        for _ in 0..3 {
            bus.publish(state_event(s));
        }
        assert_eq!(next_seq(&mut sub).await, 1);
        assert_eq!(next_seq(&mut sub).await, 2);
        assert_eq!(next_seq(&mut sub).await, 3);
    }

    #[tokio::test]
    async fn resume_replays_after_cursor_then_goes_live() {
        let bus = bus(16, 16);
        let s = SessionId::new();
        for _ in 0..5 {
            bus.publish(state_event(s));
        }
        let mut sub = bus
            .subscribe(
                all(),
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 3,
                }),
            )
            .unwrap();
        assert_eq!(sub.head().seq, 5);
        bus.publish(state_event(s));
        assert_eq!(next_seq(&mut sub).await, 4);
        assert_eq!(next_seq(&mut sub).await, 5);
        assert_eq!(next_seq(&mut sub).await, 6);
    }

    #[test]
    fn expired_and_foreign_cursors_require_snapshot() {
        let bus = bus(4, 16);
        let s = SessionId::new();
        for _ in 0..10 {
            bus.publish(state_event(s));
        }
        // Journal holds 7..=10; resuming after 6 is fine, after 5 is not.
        assert!(
            bus.subscribe(
                all(),
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 6
                })
            )
            .is_ok()
        );
        assert_eq!(
            bus.subscribe(
                all(),
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 5
                })
            )
            .unwrap_err(),
            SnapshotRequired(SnapshotReason::CursorExpired)
        );
        assert_eq!(
            bus.subscribe(
                all(),
                Some(Cursor {
                    epoch: Epoch(9),
                    seq: 9
                })
            )
            .unwrap_err(),
            SnapshotRequired(SnapshotReason::EpochChanged)
        );
        assert_eq!(
            bus.subscribe(
                all(),
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 99
                })
            )
            .unwrap_err(),
            SnapshotRequired(SnapshotReason::CursorExpired)
        );
    }

    #[test]
    fn journal_is_bounded_by_bytes_and_zero_capacity_is_clamped() {
        let bus = EventBus::new(
            Epoch(1),
            BusConfig {
                journal_capacity: 0,
                journal_bytes: 10_000,
                ..BusConfig::default()
            },
        );
        let s = SessionId::new();
        for _ in 0..10 {
            bus.publish(upsert_event(s, ItemId::new(), &"x".repeat(3_000)));
        }
        let stats = bus.stats();
        assert_eq!(stats.journal_len, 1, "capacity 0 is clamped to 1");
        let bus = EventBus::new(
            Epoch(1),
            BusConfig {
                journal_capacity: 1_000,
                journal_bytes: 10_000,
                ..BusConfig::default()
            },
        );
        for _ in 0..10 {
            bus.publish(upsert_event(s, ItemId::new(), &"x".repeat(3_000)));
        }
        let stats = bus.stats();
        assert!(stats.journal_bytes <= 10_000, "{stats:?}");
        assert_eq!(stats.journal_len, 3);
    }

    #[tokio::test]
    async fn overflowing_lane_marks_lagged_but_disconnects_do_not() {
        let bus = bus(64, 2);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let gone = bus.subscribe(all(), None).unwrap();
        drop(gone);
        let s = SessionId::new();
        for _ in 0..5 {
            bus.publish(state_event(s));
        }
        assert!(matches!(sub.next().await, Some(Delivery::Lagged)));
        assert_eq!(bus.stats().lagged, 1);
        // Neither the lagged subscriber nor the one that went away is fed any
        // more; only the lagged one is counted as a lag.
        assert_eq!(bus.stats().subscribers, 0);
    }

    #[tokio::test]
    async fn deltas_coalesce_and_upsert_supersedes() {
        let bus = bus(16, 16);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let (s, item) = (SessionId::new(), ItemId::new());
        bus.publish(delta_event(s, item, "he"));
        bus.publish(delta_event(s, item, "llo"));
        let (_, batch) = next_deltas(&mut sub).await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].delta,
            Delta::Text {
                text: "hello".into()
            }
        );
        assert_eq!(bus.stats().deltas_coalesced, 1);
        // Pending delta then upsert of the same item: only the upsert arrives.
        bus.publish(delta_event(s, item, "stale"));
        bus.publish(upsert_event(s, item, "final"));
        assert_eq!(next_seq(&mut sub).await, 1);
        assert!(sub.take_ready_deltas().is_none());
    }

    #[tokio::test]
    async fn deltas_never_overtake_earlier_durable_events() {
        let bus = bus(16, 16);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let (s, a, b) = (SessionId::new(), ItemId::new(), ItemId::new());
        // Item `a` is created, then streams; item `b` streams before anything.
        bus.publish(delta_event(s, b, "early"));
        bus.publish(upsert_event(s, a, ""));
        bus.publish(delta_event(s, a, "x"));
        // The upsert of `a` (seq 1) must be delivered before any delta batch
        // that contains `a`'s delta.
        assert_eq!(next_seq(&mut sub).await, 1);
        let (after, batch) = next_deltas(&mut sub).await;
        assert_eq!(after.seq, 1);
        let items: Vec<ItemId> = batch.iter().map(|d| d.item).collect();
        assert_eq!(items, vec![b, a], "first-arrival order");
    }

    #[tokio::test]
    async fn pending_deltas_are_byte_capped() {
        let bus = EventBus::new(
            Epoch(1),
            BusConfig {
                delta_bytes: 10,
                ..BusConfig::default()
            },
        );
        let mut sub = bus.subscribe(all(), None).unwrap();
        let s = SessionId::new();
        for _ in 0..20 {
            bus.publish(delta_event(s, ItemId::new(), "abc"));
        }
        assert_eq!(bus.stats().deltas_dropped, 17);
        let (_, batch) = next_deltas(&mut sub).await;
        assert_eq!(batch.len(), 3);
    }

    #[tokio::test]
    async fn filters_apply_to_live_and_replayed_events() {
        let bus = bus(16, 16);
        let (wanted, other) = (SessionId::new(), SessionId::new());
        bus.publish(state_event(other));
        bus.publish(state_event(wanted));
        let filter = SubscriptionFilter {
            sessions: vec![wanted],
            ..all()
        };
        let mut sub = bus
            .subscribe(
                filter,
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 0,
                }),
            )
            .unwrap();
        bus.publish(state_event(other));
        bus.publish(state_event(wanted));
        bus.publish(delta_event(other, ItemId::new(), "nope"));
        assert_eq!(next_seq(&mut sub).await, 2);
        assert_eq!(next_seq(&mut sub).await, 4);
        assert!(sub.take_ready_deltas().is_none());
    }

    #[tokio::test]
    async fn dropped_subscription_is_pruned() {
        let bus = bus(16, 16);
        let sub = bus.subscribe(all(), None).unwrap();
        assert_eq!(bus.stats().subscribers, 1);
        drop(sub);
        bus.publish(state_event(SessionId::new()));
        assert_eq!(bus.stats().subscribers, 0);
    }

    #[tokio::test]
    async fn concurrent_publishers_keep_journal_contiguous() {
        let bus = bus(100_000, 100_000);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let bus = bus.clone();
            tasks.push(tokio::spawn(async move {
                let s = SessionId::new();
                for _ in 0..1_000 {
                    bus.publish(state_event(s));
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        for expected in 1..=8_000 {
            assert_eq!(next_seq(&mut sub).await, expected);
        }
    }

    fn byte_bus(lane_bytes: usize) -> EventBus {
        EventBus::new(
            Epoch(1),
            BusConfig {
                lane_capacity: 1_000,
                lane_bytes,
                ..BusConfig::default()
            },
        )
    }

    /// An upsert of about 3,160 approximate bytes.
    fn big(s: SessionId) -> EventBody {
        upsert_event(s, ItemId::new(), &"x".repeat(3_000))
    }

    #[test]
    fn questions_and_answers_count_their_text() {
        use fleet_core::event::{ApprovalSubject, Decision};
        use fleet_core::question::{Answer, Question, QuestionDelivery, QuestionInput, Reply};
        let session = SessionId::new();
        let big = "x".repeat(10_000);
        let question = Question {
            id: "q".into(),
            header: "".into(),
            prompt: big.clone(),
            input: QuestionInput::Text { multiline: true },
            required: false,
            secret: false,
            placeholder: None,
        };
        let asked = session_event(
            session,
            EventKind::ApprovalRequested {
                request: fleet_core::event::ApprovalRequest {
                    id: fleet_core::RequestId::new(),
                    turn: fleet_core::TurnId::new(),
                    item: None,
                    subject: ApprovalSubject::Questions {
                        delivery: QuestionDelivery::Blocking,
                        questions: vec![question; 20],
                    },
                    options: Vec::new(),
                },
            },
        );
        assert!(approx_bytes(&asked) > 200_000, "{}", approx_bytes(&asked));
        let answered = session_event(
            session,
            EventKind::ApprovalResolved {
                request: fleet_core::RequestId::new(),
                decision: Decision::Answers {
                    answers: vec![Answer {
                        question: "q".into(),
                        reply: Reply::text(big),
                    }],
                },
            },
        );
        assert!(approx_bytes(&answered) > 10_000);
    }

    #[tokio::test]
    async fn a_lane_is_capped_by_bytes_as_well_as_count() {
        // Room for three 3,160-byte events, nowhere near the 1,000-slot count.
        let bus = byte_bus(10_000);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let s = SessionId::new();
        for _ in 0..3 {
            bus.publish(big(s));
        }
        assert_eq!(bus.stats().lagged, 0);
        bus.publish(big(s));
        assert_eq!(bus.stats().lagged, 1, "the fourth is over the byte cap");
        assert!(matches!(sub.next().await, Some(Delivery::Lagged)));
        // Later events are not queued for it.
        bus.publish(big(s));
        assert_eq!(bus.stats().lagged, 1, "counted once");
    }

    #[tokio::test]
    async fn consuming_frees_lane_bytes() {
        let bus = byte_bus(10_000);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let s = SessionId::new();
        for _ in 0..10 {
            for _ in 0..3 {
                bus.publish(big(s));
            }
            for _ in 0..3 {
                assert!(matches!(sub.next().await, Some(Delivery::Event(_))));
            }
        }
        assert_eq!(bus.stats().lagged, 0, "a consumer that keeps up never lags");
        assert_eq!(sub.sub.lane_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn an_event_larger_than_the_byte_cap_does_not_lag_an_empty_lane() {
        let bus = byte_bus(100);
        let mut sub = bus.subscribe(all(), None).unwrap();
        bus.publish(big(SessionId::new()));
        assert_eq!(bus.stats().lagged, 0);
        assert!(matches!(sub.next().await, Some(Delivery::Event(_))));
    }

    // ---- unjournaled command sets ------------------------------------------

    fn commands_filter(session: SessionId) -> SubscriptionFilter {
        SubscriptionFilter {
            sessions: vec![session],
            include_deltas: false,
            include_commands: true,
            ..all()
        }
    }

    fn commands_event(session: SessionId, rev: u64) -> EventBody {
        use fleet_core::commands::{CommandInfo, CommandKind, CommandSyntax, SessionCommands};
        EventBody::SessionCommands(SessionCommands {
            session,
            project: None,
            rev,
            loaded: true,
            syntax: CommandSyntax::Slash,
            commands: vec![CommandInfo::new("review", CommandKind::Skill)],
            truncated: false,
        })
    }

    async fn next_entry(sub: &mut Subscription) -> (u64, EventBody) {
        match sub.next().await {
            Some(Delivery::Event(e)) => (e.cursor.seq, (*e.body).clone()),
            other => panic!("expected event, got {other:?}"),
        }
    }

    fn rev_of(body: &EventBody) -> Option<u64> {
        match body {
            EventBody::SessionCommands(set) => Some(set.rev),
            _ => None,
        }
    }

    #[tokio::test]
    async fn a_command_set_takes_no_sequence_number_and_reaches_only_matching_subscribers() {
        let bus = bus(16, 16);
        let s = SessionId::new();
        let mut watcher = bus.subscribe(commands_filter(s), None).unwrap();
        let mut plain = bus.subscribe(all(), None).unwrap();
        let mut project_wide = bus
            .subscribe(
                SubscriptionFilter {
                    projects: vec![fleet_core::ProjectId::new()],
                    include_commands: true,
                    ..all()
                },
                None,
            )
            .unwrap();
        let mut elsewhere = bus
            .subscribe(commands_filter(SessionId::new()), None)
            .unwrap();

        bus.publish(state_event(s));
        let before = bus.stats();
        bus.publish(commands_event(s, 1));
        bus.publish(commands_event(s, 2));
        let after = bus.stats();
        assert_eq!(after.head, before.head, "no sequence number was taken");
        assert_eq!(after.journal_len, before.journal_len);
        assert_eq!(after.journal_bytes, before.journal_bytes);
        bus.publish(state_event(s));
        assert_eq!(bus.stats().head.seq, 2);

        // The watcher sees them in publish order, at the head cursor they were
        // published at: after the durable event before, before the one after.
        let seen = [
            next_entry(&mut watcher).await,
            next_entry(&mut watcher).await,
            next_entry(&mut watcher).await,
            next_entry(&mut watcher).await,
        ];
        let shape: Vec<(u64, Option<u64>)> = seen.iter().map(|(c, b)| (*c, rev_of(b))).collect();
        assert_eq!(shape, [(1, None), (1, Some(1)), (1, Some(2)), (2, None)]);

        // Everyone else sees no command set. The one with no restriction
        // sees the two durable events and nothing between them; the others'
        // scopes exclude those events too.
        let mut drained: Vec<Vec<u64>> = Vec::new();
        for sub in [&mut plain, &mut project_wide, &mut elsewhere] {
            let mut cursors = Vec::new();
            while let Ok(Some(Delivery::Event(e))) =
                tokio::time::timeout(std::time::Duration::from_millis(50), sub.next()).await
            {
                assert!(rev_of(&e.body).is_none(), "a command set reached {e:?}");
                cursors.push(e.cursor.seq);
            }
            drained.push(cursors);
        }
        assert_eq!(drained, [vec![1, 2], vec![], vec![]]);
    }

    #[tokio::test]
    async fn only_a_live_subscription_that_lists_the_session_watches_its_commands() {
        let bus = bus(16, 16);
        let s = SessionId::new();
        assert!(!bus.watches_commands(s), "nobody subscribed");
        let _plain = bus.subscribe(all(), None).unwrap();
        let _no_commands = bus
            .subscribe(
                SubscriptionFilter {
                    sessions: vec![s],
                    ..all()
                },
                None,
            )
            .unwrap();
        let _elsewhere = bus
            .subscribe(commands_filter(SessionId::new()), None)
            .unwrap();
        assert!(!bus.watches_commands(s), "no one asked for this session's");
        let watcher = bus.subscribe(commands_filter(s), None).unwrap();
        assert!(bus.watches_commands(s));
        drop(watcher);
        // A closed subscription is not a watcher (the bus prunes it lazily).
        assert!(!bus.watches_commands(s));
    }

    #[tokio::test]
    async fn a_flood_of_command_sets_evicts_nothing_and_leaves_resume_working() {
        // A journal of four: three durable events fill most of it.
        let bus = bus(4, 16);
        let s = SessionId::new();
        for _ in 0..3 {
            bus.publish(state_event(s));
        }
        let mut watcher = bus.subscribe(commands_filter(s), None).unwrap();
        for rev in 1..=500 {
            bus.publish(commands_event(s, rev));
            // Drain as a consumer would, so the lane never fills.
            let (_, body) = next_entry(&mut watcher).await;
            assert_eq!(rev_of(&body), Some(rev));
        }
        let stats = bus.stats();
        assert_eq!(stats.journal_len, 3, "{stats:?}");
        assert_eq!(stats.head.seq, 3);
        assert_eq!(stats.lagged, 0);
        // A resume from before the three durable events still replays them
        // (the cursor did not fall off the ring), and replays no command set.
        let mut resumed = bus
            .subscribe(
                commands_filter(s),
                Some(Cursor {
                    epoch: Epoch(1),
                    seq: 0,
                }),
            )
            .unwrap();
        for seq in 1..=3 {
            let (cursor, body) = next_entry(&mut resumed).await;
            assert_eq!((cursor, rev_of(&body)), (seq, None));
        }
        assert!(resumed.rx.is_empty());
    }

    #[tokio::test]
    async fn a_command_set_lags_only_the_subscribers_that_asked_for_it() {
        let bus = bus(16, 2);
        let s = SessionId::new();
        let mut watcher = bus.subscribe(commands_filter(s), None).unwrap();
        let mut plain = bus.subscribe(all(), None).unwrap();
        for rev in 1..=5 {
            bus.publish(commands_event(s, rev));
        }
        // The watcher never read: its two-slot lane overflowed.
        assert_eq!(bus.stats().lagged, 1);
        assert!(matches!(watcher.next().await, Some(Delivery::Lagged)));
        // The one that did not ask is untouched and still fed.
        bus.publish(state_event(s));
        assert_eq!(next_seq(&mut plain).await, 1);
    }

    #[tokio::test]
    async fn a_lagged_subscriber_releases_what_it_pinned_when_it_next_polls() {
        let bus = byte_bus(10_000);
        let mut sub = bus.subscribe(all(), None).unwrap();
        let s = SessionId::new();
        let item = ItemId::new();
        bus.publish(delta_event(s, item, "pending"));
        for _ in 0..4 {
            bus.publish(big(s));
        }
        // The overflow released the deltas at once; the queued events stay
        // until the consumer looks.
        assert_eq!(sub.sub.deltas.lock().bytes, 0);
        assert!(!sub.rx.is_empty());
        assert!(matches!(sub.next().await, Some(Delivery::Lagged)));
        assert!(sub.rx.is_empty(), "the queued payloads were dropped");
        assert!(matches!(sub.next().await, Some(Delivery::Lagged)));
        // A late delta is not kept for a subscriber that is already lagged.
        bus.publish(delta_event(s, item, "late"));
        assert_eq!(sub.sub.deltas.lock().bytes, 0);
    }
}
