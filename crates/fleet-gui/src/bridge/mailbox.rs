//! The hand-off between the tokio side and the UI thread.
//!
//! A coalescing mailbox rather than a channel of single events: producers
//! append whole batches under one lock acquisition, the consumer swaps the
//! entire backlog out in O(1) (no per-event channel traffic, no allocation in
//! steady state because the two `Vec`s trade places), and a single stored
//! wake permit tells the consumer something is waiting.
//!
//! **Back-pressure.** Memory is bounded: when the backlog would exceed
//! `capacity`, pending *events* are dropped (control updates are kept) and
//! the overflow flag is raised. The consumer reacts by asking the bridge to
//! re-list, which converges the model without replaying the dropped events.
//! Producers never block, so a slow UI cannot stall the daemon connection.

use std::mem;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::Notify;

use super::Update;

/// See the module docs.
#[derive(Debug)]
pub struct Mailbox {
    inner: Mutex<Inner>,
    wake: Notify,
    capacity: usize,
}

#[derive(Debug, Default)]
struct Inner {
    updates: Vec<Update>,
    overflowed: bool,
    /// Events dropped to overflow since the app started.
    dropped: u64,
}

/// What [`Mailbox::take`] found besides the updates.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Taken {
    /// Events were dropped since the last take; the model must be re-listed.
    pub overflowed: bool,
}

/// Whether `update` may be dropped when the backlog overflows: durable events
/// and a session's live deliveries (the UI re-lists and reopens afterwards).
const fn droppable(update: &Update) -> bool {
    use crate::transcript::TranscriptUpdate;
    matches!(
        update,
        Update::Event(_)
            | Update::Transcript {
                update: TranscriptUpdate::Items(_),
                ..
            }
    )
}

impl Mailbox {
    /// A mailbox holding at most `capacity` pending updates.
    #[must_use]
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                updates: Vec::with_capacity(1024),
                ..Inner::default()
            }),
            wake: Notify::new(),
            capacity,
        })
    }

    /// Appends one update.
    pub fn push(&self, update: Update) {
        let mut batch = vec![update];
        self.push_batch(&mut batch);
    }

    /// Moves every update of `batch` into the mailbox (leaving it empty, with
    /// its capacity intact) and wakes the consumer.
    pub fn push_batch(&self, batch: &mut Vec<Update>) {
        if batch.is_empty() {
            return;
        }
        {
            let mut inner = self.inner.lock();
            if inner.updates.len() + batch.len() > self.capacity {
                let before = inner.updates.len() + batch.len();
                inner.updates.retain(|u| !droppable(u));
                batch.retain(|u| !droppable(u));
                let kept = inner.updates.len() + batch.len();
                inner.dropped += (before - kept) as u64;
                inner.overflowed = true;
            }
            inner.updates.append(batch);
        }
        self.wake.notify_one();
    }

    /// Resolves when updates (may) be waiting. Wakes are not lost: one is
    /// stored if nobody is waiting.
    pub async fn wait(&self) {
        self.wake.notified().await;
    }

    /// Swaps the whole backlog into `out` (which must be empty; its capacity
    /// is recycled as the next backlog).
    pub fn take(&self, out: &mut Vec<Update>) -> Taken {
        debug_assert!(out.is_empty());
        let mut inner = self.inner.lock();
        mem::swap(&mut inner.updates, out);
        Taken {
            overflowed: mem::take(&mut inner.overflowed),
        }
    }

    /// Events dropped to overflow so far.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.inner.lock().dropped
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use fleet_core::ProjectId;
    use fleet_protocol::EventBody;

    use super::*;
    use crate::bridge::ConnState;

    fn ev() -> Update {
        Update::Event(EventBody::ProjectRemoved {
            id: ProjectId::new(),
        })
    }

    #[test]
    fn take_swaps_and_preserves_order() {
        let mb = Mailbox::new(100);
        mb.push(Update::Conn(ConnState::Connecting));
        let mut batch = vec![ev(), ev()];
        mb.push_batch(&mut batch);
        assert!(batch.is_empty());

        let mut out = Vec::new();
        assert_eq!(mb.take(&mut out), Taken::default());
        assert_eq!(out.len(), 3);
        assert!(matches!(out[0], Update::Conn(ConnState::Connecting)));
        out.clear();
        mb.take(&mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn overflow_drops_events_but_keeps_control_updates() {
        let mb = Mailbox::new(4);
        mb.push(Update::Conn(ConnState::Connecting));
        let mut batch = vec![ev(), ev(), ev()];
        mb.push_batch(&mut batch);
        // 4 pending; this batch overflows.
        let mut batch = vec![ev(), Update::Conn(ConnState::Reconnecting { attempt: 1 })];
        mb.push_batch(&mut batch);

        let mut out = Vec::new();
        let taken = mb.take(&mut out);
        assert!(taken.overflowed);
        assert_eq!(mb.dropped(), 4);
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|u| matches!(u, Update::Conn(_))));
        // The flag is consumed.
        out.clear();
        assert!(!mb.take(&mut out).overflowed);
    }

    #[tokio::test]
    async fn wake_permit_is_not_lost() {
        let mb = Mailbox::new(10);
        mb.push(ev());
        // Pushed before anyone waited: wait() must still complete.
        tokio::time::timeout(Duration::from_secs(1), mb.wait())
            .await
            .expect("stored wake permit");
    }
}
