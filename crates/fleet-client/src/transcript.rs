//! A client-side transcript: the loaded window of one session's items.
//!
//! Modelled on Zed's `AcpThread` → `ListState` split: the model owns the
//! entries and tells the view *which row changed*, so a virtualized list
//! remeasures one row instead of rebuilding everything.
//!
//! - items live in a `Vec` in transcript order, with an `ItemId → position`
//!   index (O(1) lookup, no per-event scan);
//! - a durable upsert of a **known** item is [`TranscriptChange::EntryUpdated`],
//!   an unknown one is [`TranscriptChange::NewEntry`] at the end;
//! - streaming deltas accumulate in a per-item **live buffer**
//!   ([`TranscriptModel::live`]) that the item's next upsert supersedes;
//! - [`TranscriptModel::prepend_page`] splices an older page in front
//!   (scroll-up), and [`TranscriptModel::evict_oldest`] drops the oldest
//!   loaded pages again, so the window stays bounded however long the
//!   session runs.
//!
//! # Consistency with `open_session`
//!
//! A model built from a [`SessionOpened`] drops item upserts of the first
//! subscription events whose session event `seq` is not newer than the
//! snapshot (`SessionOpened::event_seq`): the snapshot already reflects them.
//! See that type for the guarantee.
//!
//! # Placing upserts
//!
//! The daemon stamps every item with [`Item::order`] (its first-appearance
//! position in the session's store), on live upserts and in pages alike. An
//! upsert of an item the model does not hold is therefore placed by order:
//!
//! - newer than everything loaded: appended ([`TranscriptChange::NewEntry`]);
//! - older than the oldest loaded item while older history exists: ignored.
//!   The item belongs to a page that is not loaded; loading that page reads
//!   its current version from the store, and later upserts of it update it;
//! - between loaded items, or older than the oldest when the whole history is
//!   loaded: spliced in at its place ([`TranscriptChange::NewEntry`] at that
//!   index);
//! - no order (an older daemon): appended, as before.
//!
//! # Window
//!
//! Items are kept in *segments* (the snapshot, then each prepended page); a
//! segment remembers the cursor that loads the page just older than itself.
//! Eviction drops the oldest segments whole, so the loaded items stay
//! contiguous and [`TranscriptModel::before`] is always the cursor that
//! reloads whatever was dropped. When only one segment is left (a long-running
//! session whose live tail outgrew the window) the oldest *items* of that
//! segment are dropped and the cursor is rebuilt from the first item kept
//! ([`fleet_protocol::transcript_before`]), so the window bounds the total.
//! That needs the kept item's order; a model fed by a daemon that sends none
//! keeps its live items (compact by re-opening).

use std::collections::{HashMap, VecDeque};

use fleet_core::event::{Delta, EventKind, Item};
use fleet_core::model::Session;
use fleet_core::{ItemId, SessionId};
use fleet_protocol::{DeltaBatch, EventBody, SessionOpened, transcript_before};

use crate::subscription::SubscriptionItem;

/// Default [`TranscriptModel`] window: items kept before the oldest pages are
/// evicted.
pub const DEFAULT_WINDOW: usize = 5_000;

/// Most live (delta) bytes kept per item and stream.
const MAX_LIVE_BYTES: usize = 1 << 20;

/// What changed in the model; the view reacts to exactly this row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptChange {
    /// An item was appended at this index.
    NewEntry(usize),
    /// The item at this index changed (an upsert or new streamed text):
    /// remeasure that row.
    EntryUpdated(usize),
    /// The session row changed (state, title, tab order, ...).
    SessionUpdated,
    /// This many of the oldest items were evicted; every index shifted down
    /// by it.
    Evicted(usize),
    /// The model is stale (the subscription lagged or its cursor expired) and
    /// has been emptied: open the session again.
    Reset,
}

/// Text streamed to an item since its last durable upsert.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveText {
    /// Appended message / reasoning text.
    pub text: String,
    /// Appended tool output.
    pub tool_output: String,
}

/// Where an item the model does not hold goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// After everything loaded.
    End,
    /// At this index, between loaded items.
    At(usize),
    /// Not in the loaded window; a page load will bring it.
    Ignore,
}

#[derive(Debug, Clone)]
struct Segment {
    len: usize,
    /// Cursor loading the page just older than this segment.
    older: Option<String>,
}

/// The loaded window of a session's transcript. See the module docs.
#[derive(Debug, Clone)]
pub struct TranscriptModel {
    session: Session,
    steerable: bool,
    items: VecDeque<Item>,
    /// `ItemId` → absolute position; the index of an item is its position
    /// minus `base`, so prepending and evicting never re-key the map.
    positions: HashMap<ItemId, u64>,
    base: u64,
    segments: VecDeque<Segment>,
    live: HashMap<ItemId, LiveText>,
    /// Item upserts of events at or below this `seq` are already in the
    /// snapshot.
    snapshot_seq: u64,
    window: usize,
    auto_evict: bool,
    stale: bool,
}

/// Absolute positions start here so prepending (which counts down) cannot
/// underflow.
const ORIGIN: u64 = 1 << 40;

impl TranscriptModel {
    /// A model holding `items` (oldest first), with `before` the cursor for
    /// older history and `event_seq` the snapshot position (0 = none).
    #[must_use]
    pub fn new(session: Session, items: Vec<Item>, before: Option<String>, event_seq: u64) -> Self {
        let mut model = Self {
            session,
            steerable: false,
            items: VecDeque::new(),
            positions: HashMap::new(),
            base: ORIGIN,
            segments: VecDeque::new(),
            live: HashMap::new(),
            snapshot_seq: event_seq,
            window: DEFAULT_WINDOW,
            auto_evict: true,
            stale: false,
        };
        let inserted = model.push_back_all(items);
        model.segments.push_back(Segment {
            len: inserted,
            older: before,
        });
        model
    }

    /// A model from an `open_session` answer.
    #[must_use]
    pub fn from_opened(opened: SessionOpened) -> Self {
        let SessionOpened {
            session,
            items,
            before,
            event_seq,
            ..
        } = opened;
        let mut model = Self::new(session, items, before, event_seq);
        model.steerable = opened.capabilities.is_some_and(|caps| caps.steer_mid_turn);
        model
    }

    /// Whether the peer in this snapshot accepts steering.
    #[must_use]
    pub const fn steerable(&self) -> bool {
        self.steerable && !self.stale
    }

    /// Sets the window size (items kept before the oldest pages are
    /// evicted).
    #[must_use]
    pub const fn with_window(mut self, window: usize) -> Self {
        self.window = window;
        self
    }

    /// The window size: items kept before the oldest pages are evicted.
    #[must_use]
    pub const fn window(&self) -> usize {
        self.window
    }

    /// Whether appending a live item evicts the oldest pages once the window
    /// is exceeded (default on: right while following the tail). A view that
    /// is scrolled up turns it off and evicts explicitly.
    pub const fn set_auto_evict(&mut self, on: bool) {
        self.auto_evict = on;
    }

    /// The session row, as last seen.
    #[must_use]
    pub const fn session(&self) -> &Session {
        &self.session
    }

    /// Loaded items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether nothing is loaded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The item at `index`.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&Item> {
        self.items.get(index)
    }

    /// Loaded items in transcript order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Item> + '_ {
        self.items.iter()
    }

    /// Index of `id`, if loaded. O(1).
    #[must_use]
    pub fn index_of(&self, id: ItemId) -> Option<usize> {
        self.positions
            .get(&id)
            .and_then(|pos| usize::try_from(pos.checked_sub(self.base)?).ok())
    }

    /// The loaded item `id`. O(1).
    #[must_use]
    pub fn item(&self, id: ItemId) -> Option<&Item> {
        self.index_of(id).and_then(|i| self.items.get(i))
    }

    /// Streamed text not yet superseded by an upsert of `id`.
    #[must_use]
    pub fn live(&self, id: ItemId) -> Option<&LiveText> {
        self.live.get(&id)
    }

    /// Cursor for the page older than the oldest loaded item (`get_transcript`
    /// with `before`); `None` when the start of the transcript is loaded.
    #[must_use]
    pub fn before(&self) -> Option<&str> {
        self.segments.front().and_then(|s| s.older.as_deref())
    }

    /// Whether older history exists beyond what is loaded.
    #[must_use]
    pub fn has_older(&self) -> bool {
        self.before().is_some()
    }

    /// Whether a [`TranscriptChange::Reset`] emptied the model.
    #[must_use]
    pub const fn is_stale(&self) -> bool {
        self.stale
    }

    /// Applies what a subscription delivered, reporting each change.
    pub fn apply(&mut self, item: &SubscriptionItem, mut on_change: impl FnMut(TranscriptChange)) {
        match item {
            SubscriptionItem::Event(envelope) => self.apply_body(&envelope.body, &mut on_change),
            SubscriptionItem::Deltas(batch) => self.apply_deltas(batch, &mut on_change),
            SubscriptionItem::SnapshotRequired(_) => self.reset(&mut on_change),
        }
    }

    /// Applies one durable event body.
    pub fn apply_body(&mut self, body: &EventBody, on_change: &mut impl FnMut(TranscriptChange)) {
        match body {
            EventBody::Session { event, .. } if event.session == self.session.id => {
                if let EventKind::ItemUpserted { item } = &event.kind {
                    // Whatever was streamed is superseded by the full item,
                    // including when the snapshot already had this version.
                    let had_live = self.live.remove(&item.id).is_some();
                    if event.seq <= self.snapshot_seq {
                        if had_live && let Some(index) = self.index_of(item.id) {
                            on_change(TranscriptChange::EntryUpdated(index));
                        }
                        return;
                    }
                    self.upsert(item, on_change);
                }
            }
            EventBody::SessionUpserted(session) if session.id == self.session.id => {
                self.steerable &= session.harness == self.session.harness
                    && session.native.id == self.session.native.id
                    && session.state.is_live()
                    && !matches!(session.state, fleet_core::model::SessionState::Starting);
                self.session = session.clone();
                on_change(TranscriptChange::SessionUpdated);
            }
            EventBody::SnapshotRequired { .. } => self.reset(on_change),
            _ => {}
        }
    }

    fn apply_deltas(&mut self, batch: &DeltaBatch, on_change: &mut impl FnMut(TranscriptChange)) {
        for entry in &batch.items {
            if entry.session != self.session.id {
                continue;
            }
            // A delta for an item that is not loaded has nothing to show on.
            let Some(index) = self.index_of(entry.item) else {
                continue;
            };
            let live = self.live.entry(entry.item).or_default();
            let (buffer, text) = match &entry.delta {
                Delta::Text { text } => (&mut live.text, text),
                Delta::ToolOutput { text } => (&mut live.tool_output, text),
            };
            if buffer.len() + text.len() <= MAX_LIVE_BYTES {
                buffer.push_str(text);
                on_change(TranscriptChange::EntryUpdated(index));
            }
        }
    }

    fn upsert(&mut self, item: &Item, on_change: &mut impl FnMut(TranscriptChange)) {
        if let Some(index) = self.index_of(item.id) {
            let held = &mut self.items[index];
            // A harness re-upsert comes without the daemon's `source`: keep it.
            let source = held.source.take();
            held.clone_from(item);
            if held.source.is_none() {
                held.source = source;
            }
            on_change(TranscriptChange::EntryUpdated(index));
            return;
        }
        let index = match self.place(item.order) {
            Place::Ignore => return,
            Place::At(index) => {
                self.insert_at(index, item);
                index
            }
            Place::End => {
                let index = self.items.len();
                self.positions
                    .insert(item.id, self.base + self.items.len() as u64);
                self.items.push_back(item.clone());
                if let Some(newest) = self.segments.back_mut() {
                    newest.len += 1;
                }
                index
            }
        };
        on_change(TranscriptChange::NewEntry(index));
        if self.auto_evict && self.items.len() > self.window {
            let dropped = self.evict_oldest(self.window);
            if dropped > 0 {
                on_change(TranscriptChange::Evicted(dropped));
            }
        }
    }

    /// Where an unknown item with this `order` belongs (see the module docs).
    fn place(&self, order: Option<u64>) -> Place {
        let (Some(order), Some(first), Some(last)) = (
            order,
            self.items.front().and_then(|i| i.order),
            self.items.back().and_then(|i| i.order),
        ) else {
            return Place::End;
        };
        if order > last {
            Place::End
        } else if order < first {
            if self.has_older() {
                Place::Ignore
            } else {
                Place::At(0)
            }
        } else {
            Place::At(
                self.items
                    .partition_point(|i| i.order.is_some_and(|o| o < order)),
            )
        }
    }

    /// Splices `item` in at `index` (not at the end), keeping the position
    /// index and the segment lengths right.
    fn insert_at(&mut self, index: usize, item: &Item) {
        self.items.insert(index, item.clone());
        if index == 0 {
            // Like a prepend: nothing else moves.
            self.base -= 1;
            self.positions.insert(item.id, self.base);
        } else {
            for (i, later) in self.items.iter().enumerate().skip(index) {
                self.positions.insert(later.id, self.base + i as u64);
            }
        }
        let mut start = 0;
        for segment in &mut self.segments {
            if index <= start + segment.len {
                segment.len += 1;
                return;
            }
            start += segment.len;
        }
        if let Some(newest) = self.segments.back_mut() {
            newest.len += 1;
        }
    }

    fn reset(&mut self, on_change: &mut impl FnMut(TranscriptChange)) {
        self.items.clear();
        self.positions.clear();
        self.live.clear();
        self.segments.clear();
        self.segments.push_back(Segment {
            len: 0,
            older: None,
        });
        self.base = ORIGIN;
        self.stale = true;
        on_change(TranscriptChange::Reset);
    }

    /// Splices an older page (ascending, as `get_transcript` with `before`
    /// returns it) in front of the loaded items. `next` is that page's own
    /// `next` cursor (older still). Items already loaded are skipped. Returns
    /// how many were added; every index shifts up by it.
    pub fn prepend_page(&mut self, items: Vec<Item>, next: Option<String>) -> usize {
        let fresh: Vec<Item> = items
            .into_iter()
            .filter(|item| !self.positions.contains_key(&item.id))
            .collect();
        let added = fresh.len();
        self.base -= added as u64;
        for (offset, item) in fresh.iter().enumerate() {
            self.positions.insert(item.id, self.base + offset as u64);
        }
        for item in fresh.into_iter().rev() {
            self.items.push_front(item);
        }
        self.segments.push_front(Segment {
            len: added,
            older: next,
        });
        added
    }

    /// Drops the oldest loaded pages until at most `keep` items remain.
    /// Returns how many items were dropped; [`TranscriptModel::before`] then
    /// reloads them.
    ///
    /// Whole pages go first, never the newest. When only the newest page is
    /// left and it still exceeds `keep`, its oldest items go instead, if the
    /// first item kept carries an [`Item::order`] to rebuild the cursor from.
    pub fn evict_oldest(&mut self, keep: usize) -> usize {
        let mut dropped = 0;
        while self.items.len() > keep {
            if self.segments.len() > 1 {
                let Some(oldest) = self.segments.pop_front() else {
                    break;
                };
                self.drop_front(oldest.len);
                dropped += oldest.len;
                continue;
            }
            let excess = self.items.len() - keep;
            let Some(order) = self.items.get(excess).and_then(|i| i.order) else {
                break;
            };
            self.drop_front(excess);
            if let Some(segment) = self.segments.front_mut() {
                segment.len -= excess;
                segment.older = Some(transcript_before(order));
            }
            dropped += excess;
            break;
        }
        dropped
    }

    /// Removes the `n` oldest items (the caller fixes the segments).
    fn drop_front(&mut self, n: usize) {
        for _ in 0..n {
            if let Some(item) = self.items.pop_front() {
                self.positions.remove(&item.id);
                self.live.remove(&item.id);
            }
        }
        self.base += n as u64;
    }

    fn push_back_all(&mut self, items: Vec<Item>) -> usize {
        let mut added = 0;
        for item in items {
            if self.positions.contains_key(&item.id) {
                continue;
            }
            self.positions
                .insert(item.id, self.base + self.items.len() as u64);
            self.items.push_back(item);
            added += 1;
        }
        added
    }

    /// Item upserts of session events at or below this `seq` are already in
    /// the snapshot (0 = no snapshot position).
    #[must_use]
    pub const fn snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    /// Session this model shows.
    #[must_use]
    pub const fn session_id(&self) -> SessionId {
        self.session.id
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{ContentBlock, ItemBody, Role};
    use fleet_core::model::{HarnessKind, HarnessRef, NativeRef, PermissionMode, SessionState};
    use fleet_core::{SessionEvent, Timestamp};
    use fleet_protocol::{Cursor, DeltaEntry, Epoch, EventEnvelope, SubscriptionId};

    use super::*;

    fn session() -> Session {
        let id = SessionId::new();
        Session {
            pinned: false,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            native_sign_in: None,
            id,
            parent: None,
            root: id,
            depth: 0,
            project_id: None,
            worktree_id: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Fake),
            model: None,
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: None,
            title: "t".into(),
            state: SessionState::Idle,
            native: NativeRef::default(),
            created_at: Timestamp(1),
            last_active_at: Timestamp(1),
            tab_order: 1,
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        }
    }

    fn item(text: &str) -> Item {
        Item {
            id: ItemId::new(),
            turn: None,
            body: ItemBody::Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text: text.into() }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
        }
    }

    fn text_of(item: &Item) -> &str {
        let ItemBody::Message { content, .. } = &item.body else {
            panic!("not a message")
        };
        let [ContentBlock::Text { text }] = content.as_slice() else {
            panic!("not text")
        };
        text
    }

    fn upsert_event(model: &TranscriptModel, seq: u64, item: Item) -> SubscriptionItem {
        SubscriptionItem::Event(EventEnvelope {
            sub: SubscriptionId(1),
            cursor: Cursor {
                epoch: Epoch(1),
                seq,
            },
            body: EventBody::Session {
                project: None,
                event: SessionEvent {
                    session: model.session_id(),
                    seq,
                    at: Timestamp(0),
                    kind: EventKind::ItemUpserted { item },
                },
            },
        })
    }

    fn delta(model: &TranscriptModel, id: ItemId, text: &str) -> SubscriptionItem {
        SubscriptionItem::Deltas(DeltaBatch {
            sub: SubscriptionId(1),
            after: Cursor {
                epoch: Epoch(1),
                seq: 0,
            },
            items: vec![DeltaEntry {
                session: model.session_id(),
                project: None,
                item: id,
                delta: Delta::Text { text: text.into() },
            }],
        })
    }

    fn changes(model: &mut TranscriptModel, input: &SubscriptionItem) -> Vec<TranscriptChange> {
        let mut out = Vec::new();
        model.apply(input, |c| out.push(c));
        out
    }

    #[test]
    fn upserts_are_new_entries_then_updates_by_index() {
        let (a, b) = (item("a"), item("b"));
        let mut model = TranscriptModel::new(session(), vec![a.clone()], None, 0);
        let ev = upsert_event(&model, 10, b.clone());
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(1)]);
        let mut b2 = b.clone();
        b2.native_id = Some("v2".into());
        let ev = upsert_event(&model, 11, b2.clone());
        assert_eq!(
            changes(&mut model, &ev),
            [TranscriptChange::EntryUpdated(1)]
        );
        assert_eq!(model.len(), 2);
        assert_eq!(model.item(b.id), Some(&b2));
        assert_eq!(model.index_of(a.id), Some(0));
        assert_eq!(model.index_of(ItemId::new()), None);
    }

    #[test]
    fn deltas_buffer_per_item_until_the_upsert_supersedes_them() {
        let a = item("");
        let mut model = TranscriptModel::new(session(), vec![a.clone()], None, 0);
        let d = delta(&model, a.id, "he");
        assert_eq!(changes(&mut model, &d), [TranscriptChange::EntryUpdated(0)]);
        let d = delta(&model, a.id, "llo");
        changes(&mut model, &d);
        assert_eq!(model.live(a.id).unwrap().text, "hello");
        // Unknown items are ignored.
        let d = delta(&model, ItemId::new(), "x");
        assert_eq!(changes(&mut model, &d), Vec::new());
        // The full upsert replaces the row and clears the buffer.
        let ev = upsert_event(&model, 5, item_with_id(a.id, "hello"));
        assert_eq!(
            changes(&mut model, &ev),
            [TranscriptChange::EntryUpdated(0)]
        );
        assert!(model.live(a.id).is_none());
        assert_eq!(text_of(model.get(0).unwrap()), "hello");
    }

    fn item_with_id(id: ItemId, text: &str) -> Item {
        Item { id, ..item(text) }
    }

    #[test]
    fn events_already_in_the_snapshot_are_dropped() {
        let a = item("v2");
        let mut model = TranscriptModel::new(session(), vec![a.clone()], None, 100);
        // Older than the snapshot: the snapshot's version wins.
        let ev = upsert_event(&model, 99, item_with_id(a.id, "v1"));
        assert_eq!(changes(&mut model, &ev), Vec::new());
        let ev = upsert_event(&model, 100, item_with_id(a.id, "v1"));
        assert_eq!(changes(&mut model, &ev), Vec::new());
        assert_eq!(text_of(model.get(0).unwrap()), "v2");
        // Newer than the snapshot: applied.
        let ev = upsert_event(&model, 101, item_with_id(a.id, "v3"));
        assert_eq!(
            changes(&mut model, &ev),
            [TranscriptChange::EntryUpdated(0)]
        );
        // A stale-event drop still clears streamed text that the snapshot covers.
        let d = delta(&model, a.id, "zz");
        changes(&mut model, &d);
        let ev = upsert_event(&model, 50, item_with_id(a.id, "old"));
        assert_eq!(
            changes(&mut model, &ev),
            [TranscriptChange::EntryUpdated(0)]
        );
        assert!(model.live(a.id).is_none());
    }

    #[test]
    fn prepend_splices_older_pages_and_keeps_the_index_correct() {
        let newest: Vec<Item> = (6..9).map(|i| item(&format!("m{i}"))).collect();
        let mid: Vec<Item> = (3..6).map(|i| item(&format!("m{i}"))).collect();
        let oldest: Vec<Item> = (0..3).map(|i| item(&format!("m{i}"))).collect();
        let mut model = TranscriptModel::new(session(), newest.clone(), Some("c2".into()), 0);
        assert_eq!(model.before(), Some("c2"));
        assert_eq!(model.prepend_page(mid.clone(), Some("c1".into())), 3);
        assert_eq!(model.before(), Some("c1"));
        assert_eq!(model.prepend_page(oldest.clone(), None), 3);
        assert!(!model.has_older());
        let texts: Vec<&str> = model.iter().map(text_of).collect();
        assert_eq!(
            texts,
            ["m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8"]
        );
        for (i, it) in oldest.iter().chain(&mid).chain(&newest).enumerate() {
            assert_eq!(model.index_of(it.id), Some(i), "{}", text_of(it));
        }
        // Overlap is skipped.
        assert_eq!(model.prepend_page(vec![mid[0].clone()], None), 0);
        assert_eq!(model.len(), 9);
        // Live items still append after history.
        let ev = upsert_event(&model, 1, item("live"));
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(9)]);
    }

    #[test]
    fn eviction_drops_oldest_pages_and_before_reloads_them() {
        let newest: Vec<Item> = (4..8).map(|i| item(&format!("m{i}"))).collect();
        let older: Vec<Item> = (0..4).map(|i| item(&format!("m{i}"))).collect();
        let mut model = TranscriptModel::new(session(), newest.clone(), Some("older".into()), 0);
        model.prepend_page(older.clone(), None);
        assert_eq!(model.len(), 8);
        assert!(!model.has_older());
        // Keep at most 5: the oldest page goes, never the newest.
        assert_eq!(model.evict_oldest(5), 4);
        assert_eq!(model.len(), 4);
        assert_eq!(
            model.before(),
            Some("older"),
            "reloads exactly what was dropped"
        );
        assert_eq!(model.index_of(older[0].id), None);
        for (i, it) in newest.iter().enumerate() {
            assert_eq!(model.index_of(it.id), Some(i));
        }
        assert_eq!(model.evict_oldest(0), 0, "the newest page is never evicted");
        // And it can be loaded again.
        model.prepend_page(older, None);
        assert_eq!(model.len(), 8);
    }

    #[test]
    fn auto_eviction_trims_history_while_following_the_tail() {
        let hist: Vec<Item> = (0..3).map(|i| item(&format!("h{i}"))).collect();
        let tail: Vec<Item> = (0..3).map(|i| item(&format!("t{i}"))).collect();
        let mut model = TranscriptModel::new(session(), tail, Some("c".into()), 0).with_window(5);
        model.prepend_page(hist, None);
        assert_eq!(model.len(), 6);
        let ev = upsert_event(&model, 1, item("live"));
        let got = changes(&mut model, &ev);
        assert_eq!(
            got,
            [TranscriptChange::NewEntry(6), TranscriptChange::Evicted(3)]
        );
        assert_eq!(model.len(), 4);
        assert_eq!(model.before(), Some("c"));
        // A scrolled-up view can opt out.
        model.set_auto_evict(false);
        for n in 0..10 {
            let ev = upsert_event(&model, 2 + n, item("more"));
            assert_eq!(changes(&mut model, &ev).len(), 1);
        }
        assert_eq!(model.len(), 14);
    }

    #[test]
    fn snapshot_required_resets_and_session_upserts_update_the_row() {
        let mut model = TranscriptModel::new(session(), vec![item("a")], Some("c".into()), 0);
        let mut renamed = model.session().clone();
        renamed.title = "renamed".into();
        let ev = SubscriptionItem::Event(EventEnvelope {
            sub: SubscriptionId(1),
            cursor: Cursor {
                epoch: Epoch(1),
                seq: 1,
            },
            body: EventBody::SessionUpserted(renamed),
        });
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::SessionUpdated]);
        assert_eq!(model.session().title, "renamed");

        let lag = SubscriptionItem::SnapshotRequired(fleet_protocol::SnapshotReason::Lagged);
        assert_eq!(changes(&mut model, &lag), [TranscriptChange::Reset]);
        assert!(model.is_empty() && model.is_stale() && !model.has_older());
    }

    // ---- placing by order -------------------------------------------------

    /// An item the way the daemon sends it: with its position.
    fn ordered(order: u64, text: &str) -> Item {
        Item {
            order: Some(order),
            ..item(text)
        }
    }

    fn texts(model: &TranscriptModel) -> Vec<&str> {
        model.iter().map(text_of).collect()
    }

    /// The reviewer's case: the window holds `b c d`, `a` is older and still
    /// loaded nowhere; an upsert of `a` used to be appended as `[b, c, d, a]`
    /// and the later older-page splice then skipped it.
    #[test]
    #[expect(
        clippy::many_single_char_names,
        reason = "items named by their place in the alphabet read as the transcript"
    )]
    fn an_upsert_of_an_item_older_than_the_window_is_not_appended() {
        let (a, b, c, d) = (
            ordered(1, "a"),
            ordered(2, "b"),
            ordered(3, "c"),
            ordered(4, "d"),
        );
        let mut model = TranscriptModel::new(
            session(),
            vec![b.clone(), c.clone(), d.clone()],
            Some(transcript_before(2)),
            0,
        );
        let ev = upsert_event(
            &model,
            10,
            Item {
                order: Some(1),
                ..a.clone()
            },
        );
        assert_eq!(changes(&mut model, &ev), Vec::new(), "outside the window");
        assert_eq!(texts(&model), ["b", "c", "d"]);
        // Scrolling up loads it, with the version the store has.
        assert_eq!(model.prepend_page(vec![a.clone()], None), 1);
        assert_eq!(texts(&model), ["a", "b", "c", "d"]);
        // From then on its upserts update it in place.
        let mut a2 = a.clone();
        a2.native_id = Some("v2".into());
        let ev = upsert_event(&model, 11, a2.clone());
        assert_eq!(
            changes(&mut model, &ev),
            [TranscriptChange::EntryUpdated(0)]
        );
        assert_eq!(model.item(a.id), Some(&a2));
        // And a new item still goes to the end.
        let e = ordered(5, "e");
        let ev = upsert_event(&model, 12, e);
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(4)]);
        assert_eq!(texts(&model), ["a", "b", "c", "d", "e"]);
    }

    #[test]
    fn unknown_items_are_spliced_by_order_when_the_history_is_loaded() {
        let mut model = TranscriptModel::new(
            session(),
            vec![ordered(2, "b"), ordered(4, "d"), ordered(6, "f")],
            None,
            0,
        );
        // Between two loaded items.
        let c = ordered(3, "c");
        let ev = upsert_event(&model, 1, c.clone());
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(1)]);
        // Before the first, with nothing older to load: spliced at the front.
        let a = ordered(1, "a");
        let ev = upsert_event(&model, 2, a.clone());
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(0)]);
        let e = ordered(5, "e");
        let ev = upsert_event(&model, 3, e.clone());
        assert_eq!(changes(&mut model, &ev), [TranscriptChange::NewEntry(4)]);
        assert_eq!(texts(&model), ["a", "b", "c", "d", "e", "f"]);
        // The index stayed right through every splice.
        for (i, it) in model.iter().enumerate() {
            assert_eq!(model.index_of(it.id), Some(i), "{}", text_of(it));
        }
        assert_eq!(model.index_of(c.id), Some(2));
        // Segment bookkeeping survived: evicting everything evictable works.
        assert_eq!(model.evict_oldest(0), 0);
        assert_eq!(model.len(), 6);
    }

    #[test]
    fn the_newest_segment_is_trimmed_so_the_window_bounds_the_total() {
        let mut model = TranscriptModel::new(
            session(),
            (1..=4).map(|o| ordered(o, &format!("m{o}"))).collect(),
            None,
            0,
        )
        .with_window(6);
        let mut evicted = 0;
        for o in 5..=100 {
            let ev = upsert_event(&model, o, ordered(o, &format!("m{o}")));
            for change in changes(&mut model, &ev) {
                if let TranscriptChange::Evicted(n) = change {
                    evicted += n;
                }
            }
            assert!(model.len() <= 6, "bounded at {o}: {}", model.len());
        }
        assert_eq!(model.len(), 6);
        assert_eq!(evicted, 100 - 6);
        assert_eq!(texts(&model), ["m95", "m96", "m97", "m98", "m99", "m100"]);
        // The cursor reloads exactly what was dropped, oldest end first.
        assert_eq!(model.before(), Some("95"));
        assert_eq!(model.index_of(model.get(0).unwrap().id), Some(0));
        // Old history can be loaded again and the index holds.
        let page: Vec<Item> = (90..=94).map(|o| ordered(o, &format!("m{o}"))).collect();
        assert_eq!(model.prepend_page(page, Some("90".into())), 5);
        assert_eq!(model.len(), 11);
        assert_eq!(model.get(0).map(text_of), Some("m90"));
        assert_eq!(model.evict_oldest(6), 5);
        assert_eq!(model.before(), Some("95"));
    }

    #[test]
    fn without_orders_the_model_keeps_its_old_behaviour() {
        let mut model =
            TranscriptModel::new(session(), vec![item("a")], Some("c".into()), 0).with_window(2);
        for n in 0..4 {
            let ev = upsert_event(&model, 1 + n, item("live"));
            changes(&mut model, &ev);
        }
        // Order-less live items cannot be trimmed (no cursor to rebuild).
        assert_eq!(model.len(), 5);
        assert_eq!(model.before(), Some("c"));
    }
}
