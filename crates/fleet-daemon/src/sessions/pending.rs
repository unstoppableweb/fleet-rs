//! The actor's write-behind buffer for transcript items.
//!
//! A streaming harness upserts the same item many times (every chunk of an
//! assistant message, every output line of a command). Each upsert is
//! published to subscribers immediately, but writing every one to SQLite is
//! pure amplification: only the last version of an item matters. The buffer
//! keeps **one pending version per item** (latest wins) and the actor flushes
//! it on a short timer, when a message of the user comes, when a tool call
//! reaches a final status, at turn end, and when the session closes.
//!
//! Items are flushed in the order they first appeared, so the store's
//! first-appearance `seq` (the transcript order) matches the event order.
//! The buffer is bounded by count and by bytes: the actor flushes when it
//! holds [`MAX_PENDING_ITEMS`] items or [`MAX_PENDING_BYTES`] of content,
//! whatever the timer says (one item streaming a huge tool output stays one
//! item, so a count alone does not bound memory).

use std::collections::HashMap;

use fleet_core::ItemId;
use fleet_core::event::Item;
use tokio::time::Instant;

use crate::bus::item_bytes;

/// Items held back at most; reaching it forces a flush.
pub(super) const MAX_PENDING_ITEMS: usize = 128;

/// Approximate content bytes held back at most; reaching it forces a flush.
pub(super) const MAX_PENDING_BYTES: usize = 4 << 20;

/// Writer utilization (thousandths) below which the flush interval is as
/// configured.
const STRETCH_FROM: u32 = 200;
/// Writer utilization at which the interval is [`MAX_STRETCH`] times as long.
const STRETCH_FULL: u32 = 600;
/// How much longer the flush interval may become while the store is busy.
const MAX_STRETCH: u32 = 4;

/// The flush interval for a store whose writer is `load_permille` busy.
///
/// Every flush is a row write, and at thousands of streaming sessions the
/// writer, not the actors, is what runs out first (`docs/perf/scale.md`): it
/// is busy committing the same item again and again, each version a page of
/// the write-ahead log. So the interval grows linearly from `base` at 20% to
/// four times `base` at 60% busy, which cuts the rows by up to three quarters
/// where they are the problem, and is exactly `base` for any store that is not
/// near its limit. The latest version still wins and the byte and count bounds
/// still apply; what grows is the window of streaming text a crash can lose,
/// from one interval to at most [`MAX_STRETCH`] (ARCHITECTURE section 5). "Near
/// its limit" is not only a 5,000-session condition: on a slow disk a writer
/// at 1,000 sessions was measured at 31% busy, which is enough to stretch.
pub(super) fn stretched(base: std::time::Duration, load_permille: u32) -> std::time::Duration {
    if load_permille <= STRETCH_FROM || base.is_zero() {
        return base;
    }
    let span = STRETCH_FULL - STRETCH_FROM;
    let over = (load_permille - STRETCH_FROM).min(span);
    // 1.0 + (MAX_STRETCH - 1) * over / span, in thousandths.
    let factor = 1000 + (MAX_STRETCH - 1) * 1000 * over / span;
    base * factor / 1000
}

/// Pending item versions, in first-appearance order.
#[derive(Debug, Default)]
pub(super) struct PendingItems {
    items: Vec<Item>,
    index: HashMap<ItemId, usize>,
    /// Sum of [`item_bytes`] over `items`.
    bytes: usize,
    /// When the oldest pending version must be written.
    deadline: Option<Instant>,
    /// When the write of the current contents was first postponed because the
    /// store was behind (see [`PendingItems::defer`]).
    deferred_since: Option<Instant>,
}

impl PendingItems {
    pub(super) fn upsert_for_retry(
        &mut self,
        item: Item,
        flush_after: std::time::Duration,
    ) -> bool {
        let existing = self.get(item.id);
        if (existing.is_none() && self.items.len() >= MAX_PENDING_ITEMS)
            || self
                .bytes
                .saturating_sub(existing.map_or(0, item_bytes))
                .saturating_add(item_bytes(&item))
                > MAX_PENDING_BYTES
        {
            return false;
        }
        self.upsert(item, flush_after);
        true
    }

    /// Records `item` as the latest version of its id. `flush_after` arms the
    /// deadline if nothing was pending before (the deadline belongs to the
    /// oldest pending version, so a hot item cannot postpone its own write).
    pub(super) fn upsert(&mut self, item: Item, flush_after: std::time::Duration) {
        let added = item_bytes(&item);
        if let Some(&at) = self.index.get(&item.id) {
            let old = std::mem::replace(&mut self.items[at], item);
            self.bytes = self.bytes.saturating_sub(item_bytes(&old)) + added;
        } else {
            self.index.insert(item.id, self.items.len());
            self.items.push(item);
            self.bytes += added;
        }
        if self.deadline.is_none() {
            self.deadline = Some(Instant::now() + flush_after);
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.items.len()
    }

    /// Approximate content bytes held.
    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Whether the buffer reached one of its bounds and must be written now.
    pub(super) fn is_full(&self) -> bool {
        self.items.len() >= MAX_PENDING_ITEMS || self.bytes >= MAX_PENDING_BYTES
    }

    pub(super) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// The pending version of `id`, if any.
    pub(super) fn get(&self, id: ItemId) -> Option<&Item> {
        self.index.get(&id).map(|&at| &self.items[at])
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Postpones the write of everything pending to `after` from now (the
    /// store is behind; the latest versions keep replacing the pending ones,
    /// so nothing grows).
    pub(super) fn defer(&mut self, after: std::time::Duration) {
        if !self.items.is_empty() {
            let now = Instant::now();
            self.deadline = Some(now + after);
            self.deferred_since.get_or_insert(now);
        }
    }

    /// How long the write of the current contents has been postponed
    /// (zero if it never was): the caller stops deferring past a limit, so a
    /// store that stays behind cannot leave a stream unwritten indefinitely.
    pub(super) fn deferred_for(&self) -> std::time::Duration {
        self.deferred_since
            .map_or(std::time::Duration::ZERO, |at| at.elapsed())
    }

    /// Takes everything pending (oldest first) and disarms the deadline.
    pub(super) fn take(&mut self) -> Vec<Item> {
        self.index.clear();
        self.bytes = 0;
        self.deadline = None;
        self.deferred_since = None;
        std::mem::take(&mut self.items)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use fleet_core::event::{ContentBlock, ItemBody, Role};

    use super::*;

    fn item(id: ItemId, text: &str) -> Item {
        Item {
            id,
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
            hosted_message_id: None,
        }
    }

    #[test]
    fn the_flush_interval_stretches_with_writer_load_and_only_then() {
        let base = Duration::from_millis(250);
        assert_eq!(stretched(base, 0), base);
        assert_eq!(stretched(base, 200), base, "up to 20% busy: as configured");
        assert_eq!(stretched(base, 400), base * 5 / 2, "halfway: 1 + 3/2 times");
        assert_eq!(stretched(base, 600), base * 4);
        assert_eq!(stretched(base, 1000), base * 4, "capped");
        // Monotonic in the load.
        let mut last = Duration::ZERO;
        for load in 0..=1000 {
            let now = stretched(base, load);
            assert!(now >= last);
            last = now;
        }
        assert_eq!(
            stretched(Duration::ZERO, 900),
            Duration::ZERO,
            "write-through stays write-through"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deferring_moves_the_deadline_and_counts_how_long_it_has_been_put_off() {
        let a = ItemId::new();
        let mut pending = PendingItems::default();
        pending.defer(Duration::from_millis(50));
        assert!(
            pending.deadline().is_none(),
            "nothing pending, nothing to defer"
        );
        pending.upsert(item(a, "a1"), Duration::from_millis(100));
        tokio::time::advance(Duration::from_millis(100)).await;
        pending.defer(Duration::from_millis(100));
        tokio::time::advance(Duration::from_millis(100)).await;
        pending.defer(Duration::from_millis(100));
        assert_eq!(
            pending.deferred_for(),
            Duration::from_millis(100),
            "since the first postponement"
        );
        assert!(pending.deadline().is_some());
        pending.take();
        assert_eq!(pending.deferred_for(), Duration::ZERO, "a write resets it");
    }

    #[tokio::test(start_paused = true)]
    async fn latest_version_wins_and_first_appearance_order_is_kept() {
        let (a, b) = (ItemId::new(), ItemId::new());
        let mut pending = PendingItems::default();
        assert!(pending.deadline().is_none());
        pending.upsert(item(a, "a1"), Duration::from_millis(100));
        let armed = pending.deadline().unwrap();
        tokio::time::advance(Duration::from_millis(30)).await;
        pending.upsert(item(b, "b1"), Duration::from_millis(100));
        pending.upsert(item(a, "a2"), Duration::from_millis(100));
        pending.upsert(item(a, "a3"), Duration::from_millis(100));
        assert_eq!(
            pending.deadline(),
            Some(armed),
            "the oldest write sets the deadline"
        );
        assert_eq!(pending.len(), 2);
        let taken = pending.take();
        assert_eq!(taken, vec![item(a, "a3"), item(b, "b1")]);
        assert_eq!(pending.len(), 0);
        assert!(pending.deadline().is_none());
        assert_eq!(pending.take(), Vec::new());
    }

    #[tokio::test(start_paused = true)]
    async fn transcript_retry_refuses_excess_bytes_and_items_without_evicting() {
        let mut pending = PendingItems::default();
        let at = Duration::from_millis(50);
        let first = ItemId::new();
        assert!(pending.upsert_for_retry(item(first, "saved"), at));
        assert!(!pending.upsert_for_retry(item(first, &"x".repeat(MAX_PENDING_BYTES + 1)), at));
        assert_eq!(pending.get(first), Some(&item(first, "saved")));
        for _ in 1..MAX_PENDING_ITEMS {
            assert!(pending.upsert_for_retry(item(ItemId::new(), "ok"), at));
        }
        assert!(!pending.upsert_for_retry(item(ItemId::new(), "lost"), at));
        assert_eq!(pending.len(), MAX_PENDING_ITEMS);
    }

    #[tokio::test(start_paused = true)]
    async fn coalescing_is_bounded_by_bytes_as_well_as_count() {
        let mut pending = PendingItems::default();
        let id = ItemId::new();
        let flush = Duration::from_millis(100);
        // One item growing: still a single entry, but its bytes count, and
        // replacing it with a smaller version gives them back.
        pending.upsert(item(id, &"x".repeat(MAX_PENDING_BYTES / 2)), flush);
        assert_eq!(pending.len(), 1);
        assert!(!pending.is_full());
        pending.upsert(item(id, &"x".repeat(MAX_PENDING_BYTES)), flush);
        assert_eq!(pending.len(), 1, "latest version wins");
        assert!(pending.is_full(), "bytes alone force a flush");
        pending.upsert(item(id, "small"), flush);
        assert!(!pending.is_full());
        assert_eq!(pending.bytes(), 5);
        pending.upsert(item(ItemId::new(), &"y".repeat(MAX_PENDING_BYTES)), flush);
        assert!(pending.is_full());
        let taken = pending.take();
        assert_eq!(taken.len(), 2);
        assert_eq!(pending.bytes(), 0);
        assert!(!pending.is_full());
        // The count bound still applies to many small items.
        for _ in 0..MAX_PENDING_ITEMS {
            pending.upsert(item(ItemId::new(), "s"), flush);
        }
        assert!(pending.is_full());
    }
}
